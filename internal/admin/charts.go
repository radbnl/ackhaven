package admin

import (
	"fmt"
	"time"

	"relay/internal/store"
)

type chartBucket struct {
	store.HourStat
	Label, Tick string
}

// Keep empty hours on the time axis, including the current, partial hour.
func hourlyBuckets(rows []store.HourStat, since, now time.Time) []chartBucket {
	byHour := make(map[int64]store.HourStat, len(rows))
	for _, row := range rows {
		byHour[row.Hour] = row
	}
	var buckets []chartBucket
	for t := since.Truncate(time.Hour); !t.After(now); t = t.Add(time.Hour) {
		buckets = append(buckets, chartBucket{byHour[t.Unix()], t.Format("02 Jan 15:04 MST"), t.Format("15:04")})
	}
	return buckets
}

func dailyBuckets(days []statLine) []chartBucket {
	buckets := make([]chartBucket, 0, len(days))
	for i := len(days) - 1; i >= 0; i-- {
		d := days[i]
		date, _ := time.Parse("2006-01-02", d.Label)
		buckets = append(buckets, chartBucket{store.HourStat{
			Received: d.Received, Delivered: d.Delivered, Pending: d.Pending, Rejected: d.Rejected,
			DelayAvg: d.AvgDelay(), DelayMax: d.DelayMax, DurAvg: d.AvgDur(), DurMax: d.DurMax,
		}, d.Label, date.Format("02 Jan")})
	}
	return buckets
}

type chartBand struct {
	Class     string
	X, Width  int
	Y, Height float64
}

type chartColumn struct {
	Reading string
	Bands   []chartBand
	Zero    bool // a measured duration of zero, as opposed to no completed delivery
}

type chartKey struct{ Class, Label string }

type activityChart struct {
	Title, Period, Unit, UnitLabel, Empty string
	First, Middle, Last                   string
	Keys                                  []chartKey
	Columns                               []chartColumn
	Peak                                  int64
	HasData                               bool
	Selected                              int
}

type chartMetric int

func (c activityChart) Midpoint() float64 { return float64(c.Peak) / 2 }

const (
	volumeMetric chartMetric = iota
	delayMetric
	responseMetric
)

func activityPlot(metric chartMetric, period string, buckets []chartBucket) activityChart {
	c := activityChart{Period: period, Empty: "No completed deliveries in this period."}
	switch metric {
	case volumeMetric:
		c.Title, c.UnitLabel, c.Empty = "Delivery volume", "Records", "No delivery records in this period."
		c.Keys = []chartKey{{"delivered", "Delivered"}, {"pending", "Pending"}, {"rejected", "Rejected"}}
	case delayMetric:
		c.Title, c.Unit, c.UnitLabel = "Delivery delay", "s", "Seconds"
	case responseMetric:
		c.Title, c.Unit, c.UnitLabel = "Destination response time", "ms", "Milliseconds"
	}
	if metric != volumeMetric {
		c.Keys = []chartKey{{"average", "Average"}, {"maximum", "Maximum"}}
	}
	if len(buckets) > 0 {
		c.First, c.Last = buckets[0].Tick, buckets[len(buckets)-1].Tick
		if len(buckets) >= 5 {
			c.Middle = buckets[len(buckets)/2].Tick
		}
	}
	for i, b := range buckets {
		var values []int64
		col := chartColumn{}
		if metric == volumeMetric {
			values = []int64{b.Delivered, b.Pending, b.Rejected}
			col.Reading = fmt.Sprintf("%s · %d records · %d delivered · %d pending · %d rejected", b.Label, b.Received, b.Delivered, b.Pending, b.Rejected)
			if b.Received > 0 {
				c.HasData, c.Selected = true, i
			}
		} else if b.Delivered == 0 {
			col.Reading = b.Label + " · no completed deliveries"
		} else {
			avg, peak := b.DelayAvg, b.DelayMax
			if metric == responseMetric {
				avg, peak = b.DurAvg, b.DurMax
			}
			values = []int64{avg, peak}
			col.Reading = fmt.Sprintf("%s · average %d %s · maximum %d %s", b.Label, avg, c.Unit, peak, c.Unit)
			c.HasData, c.Selected, col.Zero = true, i, peak == 0
		}
		var top int64
		for i, value := range values {
			if value <= 0 {
				continue
			}
			band := chartBand{Class: c.Keys[i].Class, Width: 10, Height: float64(value)}
			if metric == volumeMetric {
				top += value // stack the mutually exclusive delivery states
			} else {
				top = value // average and maximum share a baseline
				band.X, band.Width = 6*i, 4
			}
			band.Y = float64(top)
			col.Bands = append(col.Bands, band)
			c.Peak = max(c.Peak, top)
		}
		c.Columns = append(c.Columns, col)
	}
	// Each column has a 100-unit SVG viewport and shares the same scale.
	c.Peak = max(1, c.Peak)
	for _, col := range c.Columns {
		for i := range col.Bands {
			b := &col.Bands[i]
			b.Y = 100 - 100*b.Y/float64(c.Peak)
			b.Height = 100 * b.Height / float64(c.Peak)
		}
	}
	return c
}
