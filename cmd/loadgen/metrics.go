package main

func calculateDeliveryRate(distinct, expected uint64) float64 {
	if expected == 0 {
		return 0
	}
	return 100 * float64(distinct) / float64(expected)
}
