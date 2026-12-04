package dynsampler

import (
	"fmt"
	"maps"
	"math"
	"math/rand"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPerKeyThroughputUpdateMaps(t *testing.T) {
	p := &PerKeyThroughput{
		ClearFrequencyDuration: 30 * time.Second,
		PerKeyThroughputPerSec: 5,
	}
	tsts := []struct {
		inputCount               map[string]int
		expectedSavedSampleRates map[string]int
	}{
		{
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 2,
				"four":  5,
				"five":  8,
				"six":   15,
				"seven": 45,
				"eight": 612,
				"nine":  2000,
				"ten":   10000,
			},
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 1,
				"four":  1,
				"five":  1,
				"six":   1,
				"seven": 1,
				"eight": 4,
				"nine":  13,
				"ten":   66,
			},
		},
		{
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 2,
				"four":  5,
				"five":  8,
				"six":   15,
				"seven": 45,
				"eight": 50,
				"nine":  60,
			},
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 1,
				"four":  1,
				"five":  1,
				"six":   1,
				"seven": 1,
				"eight": 1,
				"nine":  1,
			},
		},
		{
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 2,
				"four":  5,
				"five":  7,
			},
			map[string]int{
				"one":   1,
				"two":   1,
				"three": 1,
				"four":  1,
				"five":  1,
			},
		},
		{
			map[string]int{
				"one":   1000,
				"two":   1000,
				"three": 2000,
				"four":  5000,
				"five":  7000,
			},
			map[string]int{
				"one":   6,
				"two":   6,
				"three": 13,
				"four":  33,
				"five":  46,
			},
		},
		{
			map[string]int{
				"one":   1000,
				"two":   1000,
				"three": 2000,
				"four":  5000,
				"five":  70000,
			},
			map[string]int{
				"one":   6,
				"two":   6,
				"three": 13,
				"four":  33,
				"five":  466,
			},
		},
		{
			map[string]int{
				"one":   6000,
				"two":   6000,
				"three": 6000,
				"four":  6000,
				"five":  6000,
			},
			map[string]int{
				"one":   40,
				"two":   40,
				"three": 40,
				"four":  40,
				"five":  40,
			},
		},
		{
			map[string]int{
				"one": 12000,
			},
			map[string]int{
				"one": 80,
			},
		},
		{
			map[string]int{},
			map[string]int{},
		},
	}
	for i, tst := range tsts {
		p.currentCounts = tst.inputCount
		p.updateMaps()
		assert.Equal(t, len(p.currentCounts), 0)
		assert.Equal(t, p.savedSampleRates, tst.expectedSavedSampleRates, fmt.Sprintf("test %d failed", i))
	}
}

func TestPerKeyThroughputGetSampleRate(t *testing.T) {
	p := &PerKeyThroughput{}
	p.currentCounts = map[string]int{
		"one": 5,
		"two": 8,
	}
	p.savedSampleRates = map[string]int{
		"one":   10,
		"two":   1,
		"three": 5,
	}
	tsts := []struct {
		inputKey                   string
		expectedSampleRate         int
		expectedCurrentCountForKey int
	}{
		{"one", 10, 6},
		{"two", 1, 9},
		{"two", 1, 10},
		{"three", 5, 1}, // key missing from current counts
		{"three", 5, 2},
		{"four", 1, 1}, // key missing from current and saved counts
		{"four", 1, 2},
	}
	for _, tst := range tsts {
		rate := p.GetSampleRate(tst.inputKey)
		assert.Equal(t, rate, tst.expectedSampleRate)
		assert.Equal(t, p.currentCounts[tst.inputKey], tst.expectedCurrentCountForKey)
	}
}

func TestPerKeyThroughputRace(t *testing.T) {
	p := &PerKeyThroughput{
		ClearFrequencyDuration:   time.Second,
		PerKeyThroughputPerSec:   2,
		MaxTotalThroughputPerSec: 50,
		currentCounts:            map[string]int{},
		savedSampleRates:         map[string]int{},
	}
	wg := sync.WaitGroup{}
	wg.Add(1)
	wg.Add(1)
	wg.Add(1)
	// set up 100 parallel readers, each reading 1000 times
	go func() {
		for i := 0; i < 100; i++ {
			wg.Add(1)
			go func(i int) {
				for j := 0; j < 1000; j++ {
					rate := p.GetSampleRate("key" + strconv.Itoa(i))
					assert.NotEqual(t, rate, 0, "rate should never be zero")
				}
				wg.Done()
			}(i)
		}
		wg.Done()
	}()
	go func() {
		for i := 0; i < 100; i++ {
			p.updateMaps()
		}
		wg.Done()
	}()
	go func() {
		for i := 1; i <= 100; i++ {
			p.SetPerKeyThroughputPerSec(i)
			p.SetMaxTotalThroughputPerSec(i * 10)
		}
		wg.Done()
	}()
	wg.Wait()
}

func TestPerKeyThroughputMaxKeys(t *testing.T) {
	p := &PerKeyThroughput{
		MaxKeys: 3,
	}
	p.currentCounts = map[string]int{
		"one": 1,
		"two": 1,
	}
	p.savedSampleRates = map[string]int{}

	// with MaxKeys 3, we are under the key limit, so three should get added
	p.GetSampleRate("three")
	assert.Equal(t, 3, len(p.currentCounts))
	assert.Equal(t, 1, p.currentCounts["three"])
	// Now we're at 3 keys - four should not be added
	p.GetSampleRate("four")
	assert.Equal(t, 3, len(p.currentCounts))
	_, found := p.currentCounts["four"]
	assert.Equal(t, false, found)
	// We should still support bumping counts for existing keys
	p.GetSampleRate("one")
	assert.Equal(t, 3, len(p.currentCounts))
	assert.Equal(t, 2, p.currentCounts["one"])
}

func TestPerKeyThroughput_Start(t *testing.T) {
	tests := []struct {
		name                   string
		ClearFrequencySec      int
		ClearFrequencyDuration time.Duration
		wantDuration           time.Duration
		wantErr                bool
	}{
		{"sec only", 2, 0, 2 * time.Second, false},
		{"dur only", 0, 1003 * time.Millisecond, 1003 * time.Millisecond, false},
		{"default", 0, 0, 30 * time.Second, false},
		{"both", 2, 2 * time.Second, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a := &PerKeyThroughput{
				ClearFrequencySec:      tt.ClearFrequencySec,
				ClearFrequencyDuration: tt.ClearFrequencyDuration,
			}
			err := a.Start()
			if (err != nil) != tt.wantErr {
				t.Errorf("PerKeyThroughput error = %v, wantErr %v", err, tt.wantErr)
			}
			if err == nil {
				defer a.Stop()
				if tt.wantDuration != a.ClearFrequencyDuration {
					t.Errorf("PerKeyThroughput duration mismatch = want %v, got %v", tt.wantDuration, a.ClearFrequencyDuration)
				}
			}
		})
	}
}

func TestCalculateSharedLimit(t *testing.T) {
	// with a goal of 1000, a count under 2000 has rate 1, so its demand is its count
	const goal = 1000
	tsts := []struct {
		name     string
		counts   map[string]int
		maxTotal float64
		expected float64
	}{
		{"no keys", map[string]int{}, 10, math.Inf(1)},
		{"well under the maximum", map[string]int{"a": 10, "b": 20, "c": 30}, 100, math.Inf(1)},
		{"exactly at the maximum", map[string]int{"a": 10, "b": 20, "c": 30}, 60, math.Inf(1)},
		{"uniform demands", map[string]int{"a": 100, "b": 100, "c": 100, "d": 100, "e": 100}, 250, 50},
		{"long tail", map[string]int{"a": 10, "b": 20, "c": 30, "d": 100, "e": 100}, 150, 45},
		{"maximum below every demand", map[string]int{"a": 10, "b": 20, "c": 30}, 15, 5},
		{"zero counts present", map[string]int{"a": 0, "b": 0, "c": 50}, 10, 10},
		// a has 3000 events, so its demand is 1000 at rate 3. The demands sum to
		// 1500, which fits, though the counts sum to 3500.
		{"demand, not count, is compared with the maximum", map[string]int{"a": 3000, "b": 500}, 1600, math.Inf(1)},
	}
	for _, tst := range tsts {
		t.Run(tst.name, func(t *testing.T) {
			limit := calculateSharedLimit(tst.counts, goal, tst.maxTotal)
			if math.IsInf(tst.expected, 1) {
				assert.True(t, math.IsInf(limit, 1), "expected +Inf, got %v", limit)
				return
			}
			assert.InDelta(t, tst.expected, limit, 0.0001)
		})
	}
}

func TestPerKeyThroughputMaxTotalThroughput(t *testing.T) {
	tsts := []struct {
		name                     string
		perKeyThroughputPerSec   int
		maxTotalThroughputPerSec int
		inputCount               map[string]int
		expectedSavedSampleRates map[string]int
	}{
		{
			// the demands are 50, 150 and 100, which sum to 300, well under the
			// maximum, so every rate matches what the per-key goal alone gives
			name:                     "no shared limit when the demands fit",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 1000,
			inputCount:               map[string]int{"a": 50, "b": 150, "c": 300},
			expectedSavedSampleRates: map[string]int{"a": 1, "b": 1, "c": 3},
		},
		{
			// five keys each demand 100 but only 250 is available, so the shared limit is 50
			name:                     "shared limit on uniform demands",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 250,
			inputCount:               map[string]int{"a": 1000, "b": 1000, "c": 1000, "d": 1000, "e": 1000},
			expectedSavedSampleRates: map[string]int{"a": 20, "b": 20, "c": 20, "d": 20, "e": 20},
		},
		{
			// the three small keys fit under the limit of 45 and keep everything, while
			// the two heavy keys are both sampled down to that one shared limit
			name:                     "shared limit on a long tail",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 150,
			inputCount:               map[string]int{"s1": 10, "s2": 20, "s3": 30, "h1": 1000, "h2": 5000},
			expectedSavedSampleRates: map[string]int{"s1": 1, "s2": 1, "s3": 1, "h1": 23, "h2": 112},
		},
		{
			// with no maximum the rates are a: 1, b: 10, c: 10, d: 1, and the demands
			// are a: 120, b: 100, c: 100, d: 199, so the limit is 180. Only d's demand
			// is over the limit, so only its rate changes.
			name:                     "key over its goal but under the shared limit keeps its rate",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 500,
			inputCount:               map[string]int{"a": 120, "b": 1000, "c": 1000, "d": 199},
			expectedSavedSampleRates: map[string]int{"a": 1, "b": 10, "c": 10, "d": 2},
		},
		{
			name:                     "maximum below the per-key goal with one key",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 10,
			inputCount:               map[string]int{"a": 1000},
			expectedSavedSampleRates: map[string]int{"a": 100},
		},
		{
			// 55 events against a maximum of 10 needs a rate of 6, not the 5 that
			// rounding down would give
			name:                     "rate rounds up under a shared limit",
			perKeyThroughputPerSec:   100,
			maxTotalThroughputPerSec: 10,
			inputCount:               map[string]int{"a": 55},
			expectedSavedSampleRates: map[string]int{"a": 6},
		},
	}
	for _, tst := range tsts {
		t.Run(tst.name, func(t *testing.T) {
			p := &PerKeyThroughput{
				ClearFrequencyDuration:   time.Second,
				PerKeyThroughputPerSec:   tst.perKeyThroughputPerSec,
				MaxTotalThroughputPerSec: tst.maxTotalThroughputPerSec,
			}
			p.currentCounts = tst.inputCount
			p.updateMaps()
			assert.Equal(t, tst.expectedSavedSampleRates, p.savedSampleRates)
		})
	}
}

func TestPerKeyThroughputZeroMaxMatchesNoMax(t *testing.T) {
	counts := map[string]int{"a": 50, "b": 150, "c": 300, "d": 12000}

	withMax := &PerKeyThroughput{
		ClearFrequencyDuration:   time.Second,
		PerKeyThroughputPerSec:   100,
		MaxTotalThroughputPerSec: 0,
	}
	withMax.currentCounts = maps.Clone(counts)
	withMax.updateMaps()

	withoutMax := &PerKeyThroughput{
		ClearFrequencyDuration: time.Second,
		PerKeyThroughputPerSec: 100,
	}
	withoutMax.currentCounts = maps.Clone(counts)
	withoutMax.updateMaps()

	assert.Equal(t, withoutMax.savedSampleRates, withMax.savedSampleRates)
}

func TestPerKeyThroughputMaxHoldsAcrossManyKeys(t *testing.T) {
	// 500 keys each sending 199 against a maximum of 50000 land on a limit of 100,
	// giving a rate of 1.99 per key. Rounding that down would mean a rate of 1 and
	// no sampling at all, taking the output to 99500, nearly twice the maximum.
	const (
		numKeys  = 500
		perKey   = 199
		maxTotal = 50000
	)
	p := &PerKeyThroughput{
		ClearFrequencyDuration:   time.Second,
		PerKeyThroughputPerSec:   1000,
		MaxTotalThroughputPerSec: maxTotal,
	}
	counts := make(map[string]int, numKeys)
	for i := 0; i < numKeys; i++ {
		counts["key"+strconv.Itoa(i)] = perKey
	}
	p.currentCounts = counts
	p.updateMaps()

	kept := 0.0
	for k, rate := range p.savedSampleRates {
		assert.Equal(t, 2, rate, "key %s", k)
		kept += float64(perKey) / float64(rate)
	}
	assert.Len(t, p.savedSampleRates, numKeys)
	assert.LessOrEqual(t, kept, float64(maxTotal))
}

func TestPerKeyThroughputMaxHoldsWhenKeysOvershootTheirGoal(t *testing.T) {
	// In every case, each key's demand is above the per-key goal, and the maximum
	// is the sum of the per-key goals. The demands add up to more than the
	// maximum, so the sampler has to set a shared limit. The test checks that the
	// total output then stays at or under the maximum.
	tsts := []struct {
		name     string
		numKeys  int
		count    int
		perKey   int
		maxTotal int
	}{
		{"two keys just under twice the goal", 2, 190, 100, 200},
		{"one key just under twice the goal", 1, 190, 100, 100},
		{"just over the goal", 53, 101, 100, 5300},
		{"half again the goal", 10, 150, 100, 1000},
		{"just under twice the goal at scale", 200, 199, 100, 20000},
		{"just over twice the goal", 10, 201, 100, 1000},
		{"just under three times the goal", 10, 299, 100, 1000},
	}
	for _, tst := range tsts {
		t.Run(tst.name, func(t *testing.T) {
			p := &PerKeyThroughput{
				ClearFrequencyDuration:   time.Second,
				PerKeyThroughputPerSec:   tst.perKey,
				MaxTotalThroughputPerSec: tst.maxTotal,
			}
			counts := make(map[string]int, tst.numKeys)
			for i := 0; i < tst.numKeys; i++ {
				counts["key"+strconv.Itoa(i)] = tst.count
			}
			p.currentCounts = counts
			p.updateMaps()

			kept := 0.0
			for _, rate := range p.savedSampleRates {
				kept += float64(tst.count) / float64(rate)
			}
			assert.Len(t, p.savedSampleRates, tst.numKeys)
			assert.LessOrEqual(t, kept, float64(tst.maxTotal))
		})
	}
}

func TestPerKeyThroughputMaxIsNeverExceeded(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for trial := 0; trial < 5000; trial++ {
		numKeys := 1 + rng.Intn(60)
		counts := make(map[string]int, numKeys)
		for i := 0; i < numKeys; i++ {
			// a mix of keys well under their goal, keys around it and floods
			switch rng.Intn(3) {
			case 0:
				counts["key"+strconv.Itoa(i)] = 1 + rng.Intn(20)
			case 1:
				counts["key"+strconv.Itoa(i)] = 1 + rng.Intn(5000)
			default:
				counts["key"+strconv.Itoa(i)] = 1 + rng.Intn(500000)
			}
		}
		perKey := 1 + rng.Intn(2000)
		maxTotal := 1 + rng.Intn(100000)
		interval := time.Duration(1+rng.Intn(60)) * time.Second

		p := &PerKeyThroughput{
			ClearFrequencyDuration:   interval,
			PerKeyThroughputPerSec:   perKey,
			MaxTotalThroughputPerSec: maxTotal,
		}
		p.currentCounts = counts
		p.updateMaps()

		kept := 0.0
		for k, c := range counts {
			kept += float64(c) / float64(p.savedSampleRates[k])
		}
		maxPerInterval := float64(maxTotal) * interval.Seconds()
		require.LessOrEqualf(t, kept, maxPerInterval,
			"trial %d: keys=%d perKey=%d maxTotal=%d interval=%s", trial, numKeys, perKey, maxTotal, interval)
	}
}

func TestPerKeyThroughputMaxKeysExcludedFromMaxTotal(t *testing.T) {
	p := &PerKeyThroughput{
		ClearFrequencyDuration:   time.Second,
		PerKeyThroughputPerSec:   100,
		MaxTotalThroughputPerSec: 100,
		MaxKeys:                  2,
	}
	p.currentCounts = map[string]int{}
	p.savedSampleRates = map[string]int{}

	p.GetSampleRateMulti("a", 1000)
	p.GetSampleRateMulti("b", 1000)
	p.GetSampleRateMulti("c", 1000) // rejected, MaxKeys reached

	p.updateMaps()

	// only the two accepted keys contribute demand, so the limit is 50 rather than
	// the 33 three keys would have produced
	assert.Equal(t, map[string]int{"a": 20, "b": 20}, p.savedSampleRates)
}

func TestPerKeyThroughputFractionalClearFrequency(t *testing.T) {
	tsts := []struct {
		name                     string
		clearFrequencyDuration   time.Duration
		perKeyThroughputPerSec   int
		maxTotalThroughputPerSec int
		inputCount               map[string]int
		expectedSavedSampleRates map[string]int
	}{
		{
			// 10/sec over 500ms is a goal of 5 for the interval
			name:                   "sub-second interval",
			clearFrequencyDuration: 500 * time.Millisecond,
			perKeyThroughputPerSec: 10,
			inputCount:             map[string]int{"a": 100},
			expectedSavedSampleRates: map[string]int{
				"a": 20,
			},
		},
		{
			// and a maximum of 4/sec is 2 for the interval
			name:                     "sub-second interval with a maximum",
			clearFrequencyDuration:   500 * time.Millisecond,
			perKeyThroughputPerSec:   10,
			maxTotalThroughputPerSec: 4,
			inputCount:               map[string]int{"a": 100},
			expectedSavedSampleRates: map[string]int{"a": 50},
		},
		{
			// 10/sec over 1.5s is a goal of 15, not the 10 that truncating to whole
			// seconds would give
			name:                     "fractional interval above a second",
			clearFrequencyDuration:   1500 * time.Millisecond,
			perKeyThroughputPerSec:   10,
			inputCount:               map[string]int{"a": 150},
			expectedSavedSampleRates: map[string]int{"a": 10},
		},
	}
	for _, tst := range tsts {
		t.Run(tst.name, func(t *testing.T) {
			p := &PerKeyThroughput{
				ClearFrequencyDuration:   tst.clearFrequencyDuration,
				PerKeyThroughputPerSec:   tst.perKeyThroughputPerSec,
				MaxTotalThroughputPerSec: tst.maxTotalThroughputPerSec,
			}
			p.currentCounts = tst.inputCount
			p.updateMaps()
			assert.Equal(t, tst.expectedSavedSampleRates, p.savedSampleRates)
		})
	}
}

func TestPerKeyThroughputSetters(t *testing.T) {
	computedRateOfOneKeyWith1000Events := func(p *PerKeyThroughput) int {
		p.currentCounts = map[string]int{"a": 1000}
		p.updateMaps()
		return p.savedSampleRates["a"]
	}

	t.Run("SetPerKeyThroughputPerSec", func(t *testing.T) {
		tsts := []struct {
			set          int
			expectedRate int
			message      string
		}{
			{set: 50, expectedRate: 20, message: "a goal of 50 gives 1000 / 50"},
			{set: 0, expectedRate: 10, message: "0 is ignored, so the starting goal of 100 gives 1000 / 100"},
			{set: -1, expectedRate: 10, message: "-1 is ignored, so the starting goal of 100 gives 1000 / 100"},
		}
		for _, tst := range tsts {
			t.Run(strconv.Itoa(tst.set), func(t *testing.T) {
				p := &PerKeyThroughput{
					ClearFrequencyDuration: time.Second,
					PerKeyThroughputPerSec: 100,
				}
				p.SetPerKeyThroughputPerSec(tst.set)
				assert.Equal(t, tst.expectedRate, computedRateOfOneKeyWith1000Events(p), tst.message)
			})
		}
	})

	t.Run("SetMaxTotalThroughputPerSec", func(t *testing.T) {
		tsts := []struct {
			set          int
			expectedRate int
			message      string
		}{
			{set: 25, expectedRate: 40, message: "with one key, a maximum of 25 is its shared limit, giving 1000 / 25"},
			{set: 0, expectedRate: 20, message: "0 is ignored, so the starting maximum of 50 gives 1000 / 50"},
			{set: -1, expectedRate: 20, message: "-1 is ignored, so the starting maximum of 50 gives 1000 / 50"},
		}
		for _, tst := range tsts {
			t.Run(strconv.Itoa(tst.set), func(t *testing.T) {
				p := &PerKeyThroughput{
					ClearFrequencyDuration:   time.Second,
					PerKeyThroughputPerSec:   100,
					MaxTotalThroughputPerSec: 50,
				}
				p.SetMaxTotalThroughputPerSec(tst.set)
				assert.Equal(t, tst.expectedRate, computedRateOfOneKeyWith1000Events(p), tst.message)
			})
		}
	})
}
