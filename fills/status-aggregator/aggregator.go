// Package statusaggregator implements the after_upsert fill for adapter status
// aggregation. After an adapter status is upserted, it queries all adapter
// statuses for the parent resource and computes aggregated Ready/Available
// conditions on the parent's status field.
package statusaggregator

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"time"

	"gorm.io/datatypes"
	postgres "gorm.io/driver/postgres"
	"gorm.io/gorm"

	slots "github.com/example/service/out/slots"
)

// StatusAggregator implements slots.AfterUpsertSlot.
type StatusAggregator struct {
	db *gorm.DB
}

// New creates a StatusAggregator. It opens its own DB connection using
// DATABASE_URL so fills are self-contained and don't require the generator
// to pass infrastructure through the slot constructor.
func New() *StatusAggregator {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		log.Println("status-aggregator: DATABASE_URL not set, aggregation disabled")
		return &StatusAggregator{}
	}
	db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{})
	if err != nil {
		log.Printf("status-aggregator: failed to open DB: %v, aggregation disabled", err)
		return &StatusAggregator{}
	}
	return &StatusAggregator{db: db}
}

type condition struct {
	Type               string    `json:"type"`
	Status             string    `json:"status"`
	Reason             string    `json:"reason"`
	Message            string    `json:"message"`
	ObservedGeneration int32     `json:"observed_generation"`
	CreatedTime        time.Time `json:"created_time"`
	LastUpdatedTime    time.Time `json:"last_updated_time"`
	LastTransitionTime time.Time `json:"last_transition_time"`
}

type statusPayload struct {
	Conditions []condition `json:"conditions"`
}

type adapterStatusRow struct {
	Adapter            string         `gorm:"column:adapter"`
	Conditions         datatypes.JSON `gorm:"column:conditions"`
	ObservedGeneration int32          `gorm:"column:observed_generation"`
	CreatedTime        time.Time      `gorm:"column:created_time"`
	LastReportTime     time.Time      `gorm:"column:last_report_time"`
}

func (adapterStatusRow) TableName() string { return "adapter_statuses" }

func (s *StatusAggregator) Evaluate(ctx context.Context, req *slots.AfterUpsertRequest) (*slots.SlotResult, error) {
	if s.db == nil {
		return &slots.SlotResult{Ok: true}, nil
	}

	resourceType := req.PersistedFields["resource_type"]
	resourceID := req.PersistedFields["resource_id"]
	if resourceType == "" || resourceID == "" {
		return &slots.SlotResult{Ok: true}, nil
	}

	// Query all adapter statuses for this resource
	var statuses []adapterStatusRow
	if err := s.db.WithContext(ctx).
		Where("resource_type = ? AND resource_id = ?", resourceType, resourceID).
		Find(&statuses).Error; err != nil {
		return nil, fmt.Errorf("status_aggregator: query failed: %w", err)
	}

	if len(statuses) == 0 {
		return &slots.SlotResult{Ok: true}, nil
	}

	now := time.Now()
	var perAdapter []condition
	allReady := true
	var minGen int32

	for i, as := range statuses {
		var conds []condition
		_ = json.Unmarshal(as.Conditions, &conds)

		if i == 0 {
			minGen = as.ObservedGeneration
		} else if as.ObservedGeneration < minGen {
			minGen = as.ObservedGeneration
		}

		adapterOK := true
		for _, c := range conds {
			if c.Status != "True" {
				adapterOK = false
			}
		}

		status := "True"
		if !adapterOK {
			status = "False"
			allReady = false
		}

		perAdapter = append(perAdapter, condition{
			Type:               capitalize(as.Adapter) + "Successful",
			Status:             status,
			Reason:             fmt.Sprintf("Adapter %s reports %s", as.Adapter, status),
			Message:            fmt.Sprintf("Adapter %s reports %s", as.Adapter, status),
			ObservedGeneration: as.ObservedGeneration,
			CreatedTime:        as.CreatedTime,
			LastUpdatedTime:    as.LastReportTime,
			LastTransitionTime: as.LastReportTime,
		})
	}

	readyStatus, readyReason := "True", "All adapters reported Ready True for the current generation"
	if !allReady {
		readyStatus, readyReason = "False", "One or more adapters reported failure"
	}
	availStatus, availReason := readyStatus, "All adapters reported Available True for the same generation"
	if !allReady {
		availReason = "One or more adapters are not available"
	}

	final := []condition{
		{Type: "Ready", Status: readyStatus, Reason: readyReason, Message: readyReason, ObservedGeneration: minGen, CreatedTime: now, LastUpdatedTime: now, LastTransitionTime: now},
		{Type: "Available", Status: availStatus, Reason: availReason, Message: availReason, ObservedGeneration: minGen, CreatedTime: now, LastUpdatedTime: now, LastTransitionTime: now},
	}
	final = append(final, perAdapter...)

	statusJSON, _ := json.Marshal(statusPayload{Conditions: final})

	table := "clusters"
	if resourceType == "NodePool" {
		table = "node_pools"
	}
	if err := s.db.WithContext(ctx).Table(table).Where("id = ?", resourceID).Update("status", statusJSON).Error; err != nil {
		return nil, fmt.Errorf("status_aggregator: update failed: %w", err)
	}

	return &slots.SlotResult{Ok: true}, nil
}

func capitalize(s string) string {
	if s == "" {
		return s
	}
	return string(s[0]-32) + s[1:]
}
