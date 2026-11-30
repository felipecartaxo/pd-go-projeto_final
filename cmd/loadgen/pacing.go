package main

import "time"

// nextPublication returns the next absolute slot strictly after elapsed.
// Missed slots are skipped rather than replayed in an artificial burst.
func nextPublication(elapsed time.Duration, rate, burstRate int, burst, period time.Duration, aggressive bool) time.Duration {
	interval := time.Second / time.Duration(rate)
	if !aggressive {
		return (elapsed/interval + 1) * interval
	}
	base := elapsed / period * period
	phase := elapsed - base
	if phase < burst {
		step := time.Second / time.Duration(burstRate)
		next := (phase/step + 1) * step
		if next <= burst {
			return base + next
		}
		return base + burst + interval
	}
	next := burst + ((phase-burst)/interval+1)*interval
	if next <= period {
		return base + next
	}
	return base + period + time.Second/time.Duration(burstRate)
}
