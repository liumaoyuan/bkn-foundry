// Copyright openbkn.ai
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package worker

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"time"

	"github.com/openbkn-ai/bkn-foundry/comm-go/logger"

	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

const (
	defaultRuleTriggerWorkers      = 2
	defaultRuleTriggerPollInterval = time.Second
	defaultRuleTriggerLease        = 10 * time.Minute
	defaultRuleTriggerMaxAttempts  = 3
	ruleTriggerPersistTimeout      = 10 * time.Second
)

// RuleTriggerWorker drains the instance trigger outbox. Every slot claims one due event, executes
// the matching rules, and records the outcome before completing the event.
type RuleTriggerWorker struct {
	triggers  interfaces.RuleTriggerAccess
	processor interfaces.RuleTriggerProcessor
	owner     string

	enabled      bool
	workers      int
	pollInterval time.Duration
	lease        time.Duration
	maxAttempts  int
	ctx          context.Context
	cancel       context.CancelFunc
	stop         chan struct{}
	startOnce    sync.Once
	stopOnce     sync.Once
	wg           sync.WaitGroup
}

// NewRuleTriggerWorker creates one per-process worker pool.
func NewRuleTriggerWorker(appSetting *common.AppSetting, triggers interfaces.RuleTriggerAccess,
	processor interfaces.RuleTriggerProcessor) *RuleTriggerWorker {
	hostname, _ := os.Hostname()
	if len(hostname) > 64 {
		hostname = hostname[:64]
	}
	workerCtx, cancel := context.WithCancel(context.Background())
	w := &RuleTriggerWorker{
		triggers: triggers, processor: processor, owner: fmt.Sprintf("%s-%d", hostname, os.Getpid()),
		enabled: true, workers: defaultRuleTriggerWorkers, pollInterval: defaultRuleTriggerPollInterval,
		lease: defaultRuleTriggerLease, maxAttempts: defaultRuleTriggerMaxAttempts,
		ctx: workerCtx, cancel: cancel, stop: make(chan struct{}),
	}
	if appSetting != nil {
		setting := appSetting.ServerSetting
		w.enabled = setting.RuleTriggerWorkerEnabled
		if setting.RuleTriggerWorkerCount > 0 {
			w.workers = setting.RuleTriggerWorkerCount
		}
		if setting.RuleTriggerPollInterval > 0 {
			w.pollInterval = time.Duration(setting.RuleTriggerPollInterval) * time.Second
		}
		if setting.RuleTriggerLeaseSeconds > 0 {
			w.lease = time.Duration(setting.RuleTriggerLeaseSeconds) * time.Second
		}
		if setting.RuleTriggerMaxAttempts > 0 {
			w.maxAttempts = setting.RuleTriggerMaxAttempts
		}
	}
	return w
}

// Start runs the fixed worker pool.
func (w *RuleTriggerWorker) Start() {
	if w == nil {
		return
	}
	w.startOnce.Do(w.start)
}

func (w *RuleTriggerWorker) start() {
	if w == nil {
		return
	}
	if !w.enabled {
		logger.Info("RuleTriggerWorker is disabled by configuration")
		return
	}
	if w.triggers == nil || w.processor == nil {
		logger.Warn("RuleTriggerWorker is disabled because a dependency is unavailable")
		return
	}
	logger.Infof("RuleTriggerWorker starting with owner %s and %d slots", w.owner, w.workers)
	for i := 0; i < w.workers; i++ {
		w.wg.Add(1)
		go w.runSlot(i)
	}
}

// Stop waits for polling loops and active rule executions to observe cancellation.
func (w *RuleTriggerWorker) Stop() {
	if w == nil {
		return
	}
	w.stopOnce.Do(func() {
		w.cancel()
		close(w.stop)
	})
	w.wg.Wait()
}

func (w *RuleTriggerWorker) runSlot(slot int) {
	defer w.wg.Done()
	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()
	for {
		worked := w.claimAndProcess(slot)
		if worked {
			continue
		}
		select {
		case <-ticker.C:
		case <-w.stop:
			return
		}
	}
}

func (w *RuleTriggerWorker) claimAndProcess(slot int) bool {
	now := time.Now()
	owner := fmt.Sprintf("%s-%d", w.owner, slot)
	events, err := w.triggers.Claim(w.ctx, owner, now.UnixMilli(), now.Add(w.lease).UnixMilli(), 1)
	if err != nil {
		logger.Errorf("RuleTriggerWorker slot %d failed to claim an event: %v", slot, err)
		return false
	}
	if len(events) == 0 {
		return false
	}
	for _, event := range events {
		w.process(event)
	}
	return true
}

func (w *RuleTriggerWorker) process(event *interfaces.RuleTriggerEvent) {
	err := w.processor.ProcessInstanceTrigger(w.ctx, event)
	persistCtx, persistCancel := context.WithTimeout(context.Background(), ruleTriggerPersistTimeout)
	defer persistCancel()

	if err == nil {
		if completeErr := w.triggers.Complete(persistCtx, event.ID); completeErr != nil {
			logger.Errorf("RuleTriggerWorker failed to complete event %s: %v", event.ID, completeErr)
			return
		}
		logger.Infof("RuleTriggerWorker completed event %s for kn %s object type %s (%s)",
			event.ID, event.KNID, event.ObjectTypeID, event.Event)
		return
	}

	now := time.Now()
	status := interfaces.RULE_TRIGGER_STATUS_PENDING
	nextRetryAt := now.Add(ruleTriggerRetryDelay(event.AttemptCount)).UnixMilli()
	if event.AttemptCount >= w.maxAttempts {
		status = interfaces.RULE_TRIGGER_STATUS_FAILED
		nextRetryAt = now.UnixMilli()
	} else if w.ctx.Err() != nil {
		// Shutdown interrupted the event; release it promptly instead of waiting for the lease.
		nextRetryAt = now.Add(ruleTriggerRetryDelay(1)).UnixMilli()
	}
	if failErr := w.triggers.Fail(persistCtx, event.ID, status, nextRetryAt,
		ruleTriggerErrorSummary(err)); failErr != nil {
		logger.Errorf("RuleTriggerWorker failed to persist event %s failure: %v", event.ID, failErr)
		return
	}
	if status == interfaces.RULE_TRIGGER_STATUS_FAILED {
		logger.Errorf("RuleTriggerWorker marked event %s for kn %s failed after %d attempts: %v",
			event.ID, event.KNID, event.AttemptCount, err)
		return
	}
	logger.Warnf("RuleTriggerWorker will retry event %s for kn %s after attempt %d: %v",
		event.ID, event.KNID, event.AttemptCount, err)
}

func ruleTriggerRetryDelay(attempt int) time.Duration {
	var base time.Duration
	switch {
	case attempt <= 1:
		base = 5 * time.Second
	case attempt == 2:
		base = 15 * time.Second
	case attempt == 3:
		base = time.Minute
	default:
		base = 5 * time.Minute
	}
	// A small positive jitter prevents every replica from retrying at once.
	return base + time.Duration(rand.Int64N(int64(base/5)+1))
}

func ruleTriggerErrorSummary(err error) string {
	if err == nil {
		return ""
	}
	const maxCharacters = 1024
	characters := []rune(err.Error())
	if len(characters) <= maxCharacters {
		return string(characters)
	}
	return string(characters[:maxCharacters])
}
