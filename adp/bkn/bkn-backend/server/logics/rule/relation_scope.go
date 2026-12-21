// Copyright openbkn.ai
// Copyright The kweaver.ai Authors.
//
// Licensed under the Apache License, Version 2.0.
// See the LICENSE file in the project root for details.

package rule

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/openbkn-ai/bkn-foundry/comm-go/rest"

	cond "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/common/condition"
	berrors "github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/errors"
	"github.com/openbkn-ai/bkn-foundry/adp/bkn/bkn-backend/server/interfaces"
)

// ruleJoinChunkSize bounds how many subjects one relation join query carries. OpenSearch rejects
// bool queries with more than 1024 clauses, and every subject contributes one clause per mapping.
const ruleJoinChunkSize = 200

// ruleRelationJoin is one property equality pair of a direct relation, oriented from the branch
// subject to the related object type.
type ruleRelationJoin struct {
	SubjectProperty string
	SubjectField    string
	RelatedProperty string
	RelatedField    string
}

// ruleRelationScope is a resolved direct relation and the related object type it reaches from the
// branch subject.
type ruleRelationScope struct {
	Scope             interfaces.RuleScope
	Relation          *interfaces.RelationType
	RelatedObjectType *interfaces.ObjectType
	RelatedIndexName  string
	RelatedFieldsMap  map[string]*cond.ViewField
	RelatedMapping    map[string]string
	Joins             []ruleRelationJoin
}

// ruleRelatedInstance is one related instance that participates in a match. It is kept in memory so
// action previews can read its values without querying again.
type ruleRelatedInstance struct {
	Mapping           map[string]string
	InstanceID        string
	Display           string
	PrimaryKeyValues  map[string]any
	Source            map[string]any
	ObjectTypeID      string
	RelationTypeID    string
	RelationDirection string
}

// ruleRelationResolver loads and caches the relation metadata of one run. Nothing is cached across
// runs, so a relation deleted or turned non-direct between runs fails loudly.
type ruleRelationResolver struct {
	service        *ruleService
	ctx            context.Context
	knID           string
	branch         string
	subject        *interfaces.ObjectType
	subjectMapping map[string]string
	objectTypes    map[string]*interfaces.ObjectType
	indexNames     map[string]string
	relations      map[string]*interfaces.RelationType
	scopes         map[string]*ruleRelationScope
}

func newRuleRelationResolver(ctx context.Context, service *ruleService, knID string, branch string,
	subject *interfaces.ObjectType, subjectMapping map[string]string) *ruleRelationResolver {
	return &ruleRelationResolver{
		service:        service,
		ctx:            ctx,
		knID:           knID,
		branch:         branch,
		subject:        subject,
		subjectMapping: subjectMapping,
		objectTypes:    map[string]*interfaces.ObjectType{subject.OTID: subject},
		indexNames:     map[string]string{},
		relations:      map[string]*interfaces.RelationType{},
		scopes:         map[string]*ruleRelationScope{},
	}
}

func (resolver *ruleRelationResolver) invalid(key string, data map[string]any) error {
	return rest.NewHTTPError(resolver.ctx, http.StatusBadRequest, berrors.BknBackend_Rule_InvalidParameter).
		WithErrorDetails(ruleInvalidParameterDetail(resolver.ctx, key, data))
}

// resolve turns one condition scope into a resolved direct relation.
func (resolver *ruleRelationResolver) resolve(scope interfaces.RuleScope) (*ruleRelationScope, error) {
	if scope.IsSubject() {
		return nil, resolver.invalid("ConditionRelationRequired", nil)
	}
	if cached, exists := resolver.scopes[scope.Key()]; exists {
		return cached, nil
	}
	if resolver.service.rta == nil {
		return nil, resolver.invalid("ConditionRelationNotFound",
			map[string]any{"relationTypeID": scope.RelationTypeID})
	}

	relation, err := resolver.loadRelation(scope.RelationTypeID)
	if err != nil {
		return nil, err
	}
	if relation == nil {
		return nil, resolver.invalid("ConditionRelationNotFound",
			map[string]any{"relationTypeID": scope.RelationTypeID})
	}
	if relation.Type != interfaces.RELATION_TYPE_DIRECT {
		return nil, resolver.invalid("ConditionRelationNotDirect",
			map[string]any{"relationTypeID": scope.RelationTypeID})
	}
	if endpoint := resolver.relationEndpoint(relation, scope.RelationDirection); endpoint != scope.ObjectTypeID {
		return nil, resolver.invalid("ConditionRelationEndpointMismatch", map[string]any{
			"relationTypeID": scope.RelationTypeID,
			"direction":      scope.RelationDirection,
			"objectTypeID":   scope.ObjectTypeID,
		})
	}

	related, err := resolver.loadObjectType(scope.ObjectTypeID)
	if err != nil {
		return nil, err
	}
	indexName, err := resolver.loadIndexName(related)
	if err != nil {
		return nil, err
	}
	if indexName == "" {
		return nil, rest.NewHTTPError(resolver.ctx, http.StatusNotFound,
			berrors.BknBackend_Rule_RelatedObjectTypeIndexNotFound).
			WithDescription(map[string]any{"objectTypeID": related.OTID})
	}

	relatedFieldsMap, relatedMapping := buildRuleConditionFields(related)
	joins, err := resolver.buildJoins(relation, scope, relatedMapping)
	if err != nil {
		return nil, err
	}

	resolved := &ruleRelationScope{
		Scope:             scope,
		Relation:          relation,
		RelatedObjectType: related,
		RelatedIndexName:  indexName,
		RelatedFieldsMap:  relatedFieldsMap,
		RelatedMapping:    relatedMapping,
		Joins:             joins,
	}
	resolver.scopes[scope.Key()] = resolved
	return resolved, nil
}

func (resolver *ruleRelationResolver) relationEndpoint(relation *interfaces.RelationType,
	direction string) string {
	if direction == interfaces.RULE_RELATION_DIRECTION_BACKWARD {
		return relation.SourceObjectTypeID
	}
	return relation.TargetObjectTypeID
}

func (resolver *ruleRelationResolver) loadRelation(relationTypeID string) (*interfaces.RelationType, error) {
	if cached, exists := resolver.relations[relationTypeID]; exists {
		return cached, nil
	}
	relations, err := resolver.service.rta.GetRelationTypesByIDs(resolver.ctx, resolver.knID,
		resolver.branch, []string{relationTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(resolver.ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(relations) == 0 {
		resolver.relations[relationTypeID] = nil
		return nil, nil
	}
	resolver.relations[relationTypeID] = relations[0]
	return relations[0], nil
}

func (resolver *ruleRelationResolver) loadObjectType(objectTypeID string) (*interfaces.ObjectType, error) {
	if cached, exists := resolver.objectTypes[objectTypeID]; exists {
		return cached, nil
	}
	objectTypes, err := resolver.service.ota.GetObjectTypesByIDs(resolver.ctx, nil, resolver.knID,
		resolver.branch, []string{objectTypeID})
	if err != nil {
		return nil, rest.NewHTTPError(resolver.ctx, http.StatusInternalServerError,
			berrors.BknBackend_Rule_InternalError).WithErrorDetails(err.Error())
	}
	if len(objectTypes) == 0 {
		return nil, rest.NewHTTPError(resolver.ctx, http.StatusNotFound,
			berrors.BknBackend_Rule_ObjectTypeNotFound).
			WithDescription(map[string]any{"objectTypeID": objectTypeID})
	}
	resolver.objectTypes[objectTypeID] = objectTypes[0]
	return objectTypes[0], nil
}

func (resolver *ruleRelationResolver) loadIndexName(objectType *interfaces.ObjectType) (string, error) {
	if cached, exists := resolver.indexNames[objectType.OTID]; exists {
		return cached, nil
	}
	indexName, err := resolver.service.objectTypeIndexName(resolver.ctx, objectType)
	if err != nil {
		return "", err
	}
	resolver.indexNames[objectType.OTID] = indexName
	return indexName, nil
}

// buildJoins orients every mapping pair from the subject toward the related object type and verifies
// both properties belong to their object types.
func (resolver *ruleRelationResolver) buildJoins(relation *interfaces.RelationType,
	scope interfaces.RuleScope, relatedMapping map[string]string) ([]ruleRelationJoin, error) {
	mappings, err := directRelationMappings(relation)
	if err != nil || len(mappings) == 0 {
		reason := "mapping_rules is empty"
		if err != nil {
			reason = err.Error()
		}
		return nil, relationMappingError(resolver.ctx, relation.RTID, reason)
	}

	joins := make([]ruleRelationJoin, 0, len(mappings))
	for _, mapping := range mappings {
		subjectProperty := strings.TrimSpace(mapping.SourceProp.Name)
		relatedProperty := strings.TrimSpace(mapping.TargetProp.Name)
		if scope.RelationDirection == interfaces.RULE_RELATION_DIRECTION_BACKWARD {
			subjectProperty, relatedProperty = relatedProperty, subjectProperty
		}
		subjectField, subjectOK := resolver.subjectMapping[subjectProperty]
		relatedField, relatedOK := relatedMapping[relatedProperty]
		if !subjectOK {
			return nil, relationMappingError(resolver.ctx, relation.RTID,
				fmt.Sprintf("subject property '%s' does not exist", subjectProperty))
		}
		if !relatedOK {
			return nil, relationMappingError(resolver.ctx, relation.RTID,
				fmt.Sprintf("related property '%s' does not exist", relatedProperty))
		}
		joins = append(joins, ruleRelationJoin{
			SubjectProperty: subjectProperty,
			SubjectField:    subjectField,
			RelatedProperty: relatedProperty,
			RelatedField:    relatedField,
		})
	}
	return joins, nil
}

func relationMappingError(ctx context.Context, relationTypeID string, reason string) error {
	return rest.NewHTTPError(ctx, http.StatusBadRequest, berrors.BknBackend_Rule_RelationMappingInvalid).
		WithDescription(map[string]any{"relationTypeID": relationTypeID, "reason": reason}).
		WithErrorDetails(reason)
}

// directRelationMappings accepts the concrete type the relation access layer stores for direct
// relations, and falls back to JSON for callers that hand over a decoded value.
func directRelationMappings(relation *interfaces.RelationType) ([]interfaces.Mapping, error) {
	switch mappings := relation.MappingRules.(type) {
	case []interfaces.Mapping:
		return mappings, nil
	case *[]interfaces.Mapping:
		if mappings == nil {
			return nil, nil
		}
		return *mappings, nil
	case nil:
		return nil, nil
	default:
		encoded, err := json.Marshal(mappings)
		if err != nil {
			return nil, err
		}
		var decoded []interfaces.Mapping
		if err = json.Unmarshal(encoded, &decoded); err != nil {
			return nil, err
		}
		return decoded, nil
	}
}

// relatedInstances loads every related instance that is joined to at least one base subject and
// satisfies cfg. The mapping from related instances back to subjects is derived from the same join
// values, so composite and array keys keep their exact semantics.
func (resolver *ruleRelationResolver) relatedInstances(scope *ruleRelationScope,
	cfg *cond.CondCfg, base []*ruleInstanceResult) (map[string]map[string]*ruleRelatedInstance, error) {
	subjectIndex := buildRuleSubjectJoinIndex(scope.Joins, base, resolver.subjectMapping)
	hitsByID := make(map[string]map[string]any)

	for start := 0; start < len(base); start += ruleJoinChunkSize {
		end := min(start+ruleJoinChunkSize, len(base))
		subjectCondition := buildRuleSubjectJoinCondition(scope.Joins, base[start:end],
			resolver.subjectMapping)
		if subjectCondition == nil {
			continue
		}
		combined := combineRuleConditions(subjectCondition, cfg)
		instances, err := resolver.service.searchRuleInstances(resolver.ctx,
			scope.RelatedObjectType, scope.RelatedIndexName, scope.RelatedMapping, combined,
			scope.RelatedFieldsMap, interfaces.RuleRunRelatedInstanceLimitMax+1)
		if err != nil {
			return nil, err
		}
		for _, instance := range instances {
			if _, duplicate := hitsByID[instance.InstanceID]; duplicate {
				continue
			}
			if len(hitsByID) >= interfaces.RuleRunRelatedInstanceLimitMax {
				return nil, rest.NewHTTPError(resolver.ctx, http.StatusBadRequest,
					berrors.BknBackend_Rule_RelatedInstancesLimitExceeded).
					WithDescription(map[string]any{
						"relationTypeID": scope.Relation.RTID,
						"max":            interfaces.RuleRunRelatedInstanceLimitMax,
					})
			}
			hitsByID[instance.InstanceID] = instance.Source
		}
	}

	bindings := make(map[string]map[string]*ruleRelatedInstance)
	totalBindings := 0
	for instanceID, source := range hitsByID {
		subjectIDs := matchRuleRelatedSubjects(scope.Joins, subjectIndex, source, scope.RelatedMapping)
		if len(subjectIDs) == 0 {
			continue
		}
		related := &ruleRelatedInstance{
			Mapping:           scope.RelatedMapping,
			InstanceID:        instanceID,
			Display:           ruleRelatedInstanceDisplay(scope.RelatedObjectType, source, scope.RelatedMapping),
			PrimaryKeyValues:  rulePrimaryKeyValues(scope.RelatedObjectType, source, scope.RelatedMapping),
			Source:            source,
			ObjectTypeID:      scope.RelatedObjectType.OTID,
			RelationTypeID:    scope.Scope.RelationTypeID,
			RelationDirection: scope.Scope.RelationDirection,
		}
		for subjectID := range subjectIDs {
			totalBindings++
			if totalBindings > interfaces.RuleRunBindingsLimitMax {
				return nil, rest.NewHTTPError(resolver.ctx, http.StatusBadRequest,
					berrors.BknBackend_Rule_BindingsLimitExceeded).
					WithDescription(map[string]any{"max": interfaces.RuleRunBindingsLimitMax})
			}
			if bindings[subjectID] == nil {
				bindings[subjectID] = make(map[string]*ruleRelatedInstance)
			}
			bindings[subjectID][instanceID] = related
		}
	}
	return bindings, nil
}

// relatedInstancesForSubject loads every instance of a scope connected to one subject. It backs
// update targets whose relation the branch condition never referenced, where no witness exists.
func (resolver *ruleRelationResolver) relatedInstancesForSubject(scope *ruleRelationScope,
	subject *ruleInstanceResult) (map[string]*ruleRelatedInstance, error) {
	bindings, err := resolver.relatedInstances(scope, nil, []*ruleInstanceResult{subject})
	if err != nil {
		return nil, err
	}
	return bindings[subject.InstanceID], nil
}

func ruleRelatedInstanceDisplay(objectType *interfaces.ObjectType, source map[string]any,
	mapping map[string]string) string {
	display := ""
	if objectType.DisplayKey != "" {
		display = fmt.Sprint(lookupRuleSourceValue(source, objectType.DisplayKey, mapping))
	}
	if display == "" || display == "<nil>" {
		display = ruleRelatedInstanceID(objectType, source, mapping)
	}
	return display
}

func ruleRelatedInstanceID(objectType *interfaces.ObjectType, source map[string]any,
	mapping map[string]string) string {
	instanceID, _ := ruleInstanceIdentity(objectType, source, mapping)
	return instanceID
}

// buildRuleSubjectJoinIndex indexes subject IDs by every join value, so one related instance can be
// mapped back to all subjects it connects to.
func buildRuleSubjectJoinIndex(joins []ruleRelationJoin, base []*ruleInstanceResult,
	subjectMapping map[string]string) []map[string]map[string]struct{} {
	indexes := make([]map[string]map[string]struct{}, len(joins))
	for index, join := range joins {
		indexes[index] = make(map[string]map[string]struct{})
		for _, instance := range base {
			for _, value := range ruleJoinValues(instance.Source, join.SubjectProperty, subjectMapping) {
				key := ruleJoinValueKey(value)
				if indexes[index][key] == nil {
					indexes[index][key] = make(map[string]struct{})
				}
				indexes[index][key][instance.InstanceID] = struct{}{}
			}
		}
	}
	return indexes
}

// matchRuleRelatedSubjects intersects, across every mapping pair, the subjects whose join value
// equals one of the related instance's values.
func matchRuleRelatedSubjects(joins []ruleRelationJoin, subjectIndex []map[string]map[string]struct{},
	relatedSource map[string]any, relatedMapping map[string]string) map[string]struct{} {
	var matched map[string]struct{}
	for index, join := range joins {
		candidates := make(map[string]struct{})
		values := ruleJoinValues(relatedSource, join.RelatedProperty, relatedMapping)
		for _, value := range values {
			for subjectID := range subjectIndex[index][ruleJoinValueKey(value)] {
				candidates[subjectID] = struct{}{}
			}
		}
		if matched == nil {
			matched = candidates
			continue
		}
		for subjectID := range matched {
			if _, exists := candidates[subjectID]; !exists {
				delete(matched, subjectID)
			}
		}
	}
	if matched == nil {
		return map[string]struct{}{}
	}
	return matched
}

// buildRuleSubjectJoinCondition builds one OR over subjects of an AND over mapping equalities. An
// array subject value expands to one equality per element.
func buildRuleSubjectJoinCondition(joins []ruleRelationJoin, base []*ruleInstanceResult,
	subjectMapping map[string]string) *cond.CondCfg {
	subjectConditions := make([]*cond.CondCfg, 0, len(base))
	for _, instance := range base {
		joinConditions := make([]*cond.CondCfg, 0, len(joins))
		for _, join := range joins {
			values := ruleJoinValues(instance.Source, join.SubjectProperty, subjectMapping)
			if len(values) == 0 {
				joinConditions = nil
				break
			}
			valueConditions := make([]*cond.CondCfg, 0, len(values))
			for _, value := range values {
				valueConditions = append(valueConditions, &cond.CondCfg{
					Field:     join.RelatedField,
					Operation: cond.OperationEq,
					ValueOptCfg: cond.ValueOptCfg{
						ValueFrom: cond.ValueFrom_Const,
						Value:     value,
					},
				})
			}
			joinConditions = append(joinConditions, combineRuleOr(valueConditions))
		}
		if len(joinConditions) == 0 {
			continue
		}
		subjectConditions = append(subjectConditions, combineRuleAnd(joinConditions))
	}
	if len(subjectConditions) == 0 {
		return nil
	}
	return combineRuleOr(subjectConditions)
}

func combineRuleAnd(conditions []*cond.CondCfg) *cond.CondCfg {
	if len(conditions) == 1 {
		return conditions[0]
	}
	return &cond.CondCfg{Operation: cond.OperationAnd, SubConds: conditions}
}

func combineRuleOr(conditions []*cond.CondCfg) *cond.CondCfg {
	if len(conditions) == 1 {
		return conditions[0]
	}
	return &cond.CondCfg{Operation: cond.OperationOr, SubConds: conditions}
}

// ruleJoinValues reads a property and expands arrays into one value per element. Missing, null and
// blank values yield nothing: a subject without a join value has no related instances.
func ruleJoinValues(source map[string]any, property string, mapping map[string]string) []any {
	value, exists := lookupRuleActionSourceValue(source, property, mapping)
	if !exists || value == nil {
		return nil
	}
	if list, ok := value.([]any); ok {
		values := make([]any, 0, len(list))
		for _, item := range list {
			if item != nil {
				values = append(values, item)
			}
		}
		return values
	}
	if isBlankRuleValue(value) {
		return nil
	}
	return []any{value}
}

// ruleJoinValueKey canonicalizes join values so a value read from the subject index and the same
// value read from the related index compare equal even when their Go types differ.
func ruleJoinValueKey(value any) string {
	switch typed := value.(type) {
	case nil:
		return ""
	case string:
		return "s:" + typed
	case bool:
		return "b:" + strconv.FormatBool(typed)
	case json.Number:
		return "n:" + typed.String()
	case float64:
		return "n:" + strconv.FormatFloat(typed, 'f', -1, 64)
	case float32:
		return "n:" + strconv.FormatFloat(float64(typed), 'f', -1, 64)
	case int:
		return "n:" + strconv.Itoa(typed)
	case int32:
		return "n:" + strconv.FormatInt(int64(typed), 10)
	case int64:
		return "n:" + strconv.FormatInt(typed, 10)
	default:
		encoded, err := json.Marshal(value)
		if err != nil {
			return fmt.Sprintf("%T:%v", value, value)
		}
		return "j:" + string(encoded)
	}
}
