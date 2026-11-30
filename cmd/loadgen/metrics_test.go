package main

import "testing"

func TestDeliveryRate(t *testing.T) {
	for _, v := range []struct {
		d, e uint64
		want float64
	}{{0, 0, 0}, {75, 100, 75}, {100, 100, 100}} {
		if got := calculateDeliveryRate(v.d, v.e); got != v.want {
			t.Fatalf("got %v want %v", got, v.want)
		}
	}
}
