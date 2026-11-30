package main

import (
	"fmt"
	"os"
	"strings"
	"time"
)

type deliveryObservation struct{ observedMS, sentMS int64 }
type recoveryResult struct {
	Client            string `json:"client"`
	DetectionMS       *int64 `json:"detection_after_fault_ms"`
	RestoredMS        *int64 `json:"restored_after_fault_ms"`
	FirstDeliveryMS   *int64 `json:"first_delivery_after_restore_ms"`
	RecoveryMS        *int64 `json:"recovery_after_fault_ms"`
	LastBeforeFaultMS *int64 `json:"last_delivery_before_fault_elapsed_ms"`
}

func readFaultMarker(path string, started time.Time, elapsed time.Duration) (time.Time, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}, err
	}
	t, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(strings.TrimPrefix(string(b), "\ufeff")))
	if err != nil {
		return t, err
	}
	if t.Before(started) || !t.Before(started.Add(elapsed)) {
		return t, fmt.Errorf("fault marker outside load window")
	}
	return t, nil
}
func summarizeRecovery(client string, fault int64, events []brokerEvent, deliveries []deliveryObservation) recoveryResult {
	r := recoveryResult{Client: client}
	var restored *int64
	for _, e := range events {
		if e.Client != client || e.ElapsedMS < fault {
			continue
		}
		d := e.ElapsedMS - fault
		if e.Type == "FailureDetected" && e.Broker == 1 && (r.DetectionMS == nil || d < *r.DetectionMS) {
			r.DetectionMS = &d
		}
		if e.Type == "BrokerChanged" && e.Broker == 2 && (restored == nil || e.ElapsedMS < *restored) {
			v := e.ElapsedMS
			restored = &v
			r.RestoredMS = &d
		}
	}
	for _, d := range deliveries {
		if d.observedMS < fault && (r.LastBeforeFaultMS == nil || d.observedMS > *r.LastBeforeFaultMS) {
			v := d.observedMS
			r.LastBeforeFaultMS = &v
		}
		if restored != nil && d.observedMS >= *restored && d.sentMS >= *restored {
			v := d.observedMS - fault
			if r.RecoveryMS == nil || v < *r.RecoveryMS {
				r.RecoveryMS = &v
				after := d.observedMS - *restored
				r.FirstDeliveryMS = &after
			}
		}
	}
	return r
}
