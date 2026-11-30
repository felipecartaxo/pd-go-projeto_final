package main

import "testing"

func TestSummarizeRecovery(t *testing.T) {
	events := []brokerEvent{{Client: "sub-1", Type: "FailureDetected", Broker: 1, ElapsedMS: 120}, {Client: "sub-1", Type: "BrokerChanged", Broker: 2, ElapsedMS: 150}}
	r := summarizeRecovery("sub-1", 100, events, []deliveryObservation{{90, 80}, {155, 95}, {160, 151}})
	if r.DetectionMS == nil || *r.DetectionMS != 20 || r.RestoredMS == nil || *r.RestoredMS != 50 || r.RecoveryMS == nil || *r.RecoveryMS != 60 || *r.FirstDeliveryMS != 10 || *r.LastBeforeFaultMS != 90 {
		t.Fatalf("unexpected recovery: %+v", r)
	}
}
func TestRecoveryMissingEvidence(t *testing.T) {
	r := summarizeRecovery("sub-1", 100, nil, []deliveryObservation{{150, 140}})
	if r.RecoveryMS != nil || r.RestoredMS != nil {
		t.Fatal("missing evidence must remain null")
	}
}
