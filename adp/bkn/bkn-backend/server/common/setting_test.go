// Copyright openbkn.ai
//
// Licensed under the OpenBKN License. See LICENSE-OPENBKN.txt in the project root.

package common

import (
	"testing"

	"github.com/spf13/viper"
)

// An external configuration rendered from an older template has no rule trigger switch. The
// missing key must not unmarshal to false: that silently stops instance writes from triggering
// rules, while a deployed configuration that sets the key to false must still be honoured.
func TestApplySettingDefaultsRuleTriggerWorkerEnabled(t *testing.T) {
	tests := []struct {
		name     string
		explicit *bool
		want     bool
	}{
		{name: "key absent keeps the worker enabled", explicit: nil, want: true},
		{name: "explicit true keeps the worker enabled", explicit: boolPtr(true), want: true},
		{name: "explicit false disables the worker", explicit: boolPtr(false), want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			vp := viper.New()
			if tt.explicit != nil {
				vp.Set("server.ruleTriggerWorkerEnabled", *tt.explicit)
			}
			applySettingDefaults(vp)
			if got := vp.GetBool("server.ruleTriggerWorkerEnabled"); got != tt.want {
				t.Fatalf("ruleTriggerWorkerEnabled = %v, want %v", got, tt.want)
			}
		})
	}
}

// A missing proxy sync switch keeps the worker enabled as well; the behaviour predates the rule
// trigger switch and must not regress while the defaults are shared.
func TestApplySettingDefaultsProxySyncWorkerEnabled(t *testing.T) {
	vp := viper.New()
	applySettingDefaults(vp)
	if !vp.GetBool("server.proxySyncWorkerEnabled") {
		t.Fatal("proxySyncWorkerEnabled should default to true")
	}
}

func boolPtr(value bool) *bool {
	return &value
}
