package admin

import (
	"context"
	"net/http"
	"sort"
	"strconv"
	"time"

	"relay/internal/store"
)

type statLine struct {
	Label                                  string
	Received, Delivered, Rejected, Pending int64
	Attempts, DelaySum, DelayMax           int64
	DurSum, DurMax                         int64
}

func (l *statLine) add(r store.StatRow) {
	l.Received += r.Count
	l.Attempts += r.Attempts
	switch r.Status {
	case store.StatusDelivered:
		l.Delivered += r.Count
		l.DelaySum += r.DelaySum
		l.DelayMax = max(l.DelayMax, r.DelayMax)
		l.DurSum += r.DurSum
		l.DurMax = max(l.DurMax, r.DurMax)
	case store.StatusRejected:
		l.Rejected += r.Count
	default:
		l.Pending += r.Count
	}
}

// SuccessPct is the share of finished events that was delivered.
func (l statLine) SuccessPct() string {
	done := l.Finished()
	if done == 0 {
		return "–"
	}
	return strconv.FormatFloat(float64(l.Delivered)*100/float64(done), 'f', 1, 64) + "%"
}

func (l statLine) Finished() int64 { return l.Delivered + l.Rejected }

func (l statLine) AvgAttempts() string {
	if l.Received == 0 {
		return "–"
	}
	return strconv.FormatFloat(float64(l.Attempts)/float64(l.Received), 'f', 2, 64)
}

// AvgDelay is the average time between receipt and delivery, in seconds.
func (l statLine) AvgDelay() int64 {
	if l.Delivered == 0 {
		return 0
	}
	return l.DelaySum / l.Delivered
}

// statsPage shows what happened to the events of the last days. Events
// older than keep_days are gone, so the period cannot reach further back.
func (s *Server) statsPage(w http.ResponseWriter, r *http.Request, sess *session) {
	days, _ := strconv.Atoi(r.URL.Query().Get("days"))
	if days != 1 && days != 7 && days != 30 {
		days = 7
	}
	now := s.o.Now()
	stats, err := s.periodStats(r.Context(), now, days)
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	types, _ := s.o.Store.EventTypeStats(r.Context(), stats.start.Unix())
	if len(types) == 1 && types[0].Type == "" {
		types = nil // no source reads an event type
	}
	hourStart := now.Truncate(time.Hour).Add(-23 * time.Hour)
	if days == 1 {
		hourStart = stats.start
	}
	hourRows, err := s.o.Store.HourlyStats(r.Context(), hourStart.Unix())
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	var hours []hourLine
	for _, h := range hourRows {
		hours = append(hours, hourLine{HourStat: h, Slow: h.DelayMax >= slowDelaySeconds})
	}
	viewer := sess.user.Role == store.RoleViewer
	var destinations []destinationLine
	if viewer {
		stats.bySource = nil
		types = nil
	} else {
		for _, d := range stats.performance.Destinations {
			line := destinationLine{DestinationStats: d, Name: "Removed destination"}
			if src, ok := s.o.Sources.ByID(d.SourceID); ok {
				if d.EndpointID == 0 {
					line.Name, line.Target = "Primary destination", src.Target
				} else if endpoint, ok := src.Endpoint(d.EndpointID); ok {
					line.Name, line.Target = endpoint.Name, endpoint.Target
				}
			}
			destinations = append(destinations, line)
		}
	}
	period := strconv.Itoa(days) + " days · by receipt date"
	buckets := dailyBuckets(stats.byDay)
	if days == 1 {
		period = "Today · by receipt hour"
		buckets = hourlyBuckets(hourRows, stats.start, now)
	}
	capacity, err := s.queueCapacity(r.Context(), now.Unix(), "")
	if err != nil {
		s.fail(w, sess, err)
		return
	}
	s.render(w, http.StatusOK, "stats", page{Viewer: viewer, Title: "Statistics", Nav: "stats", CSRF: sess.csrf, Data: map[string]any{
		"Performance": stats.performance, "Destinations": destinations, "Days": days, "Hours": hours, "Types": types, "Total": stats.total, "ByDay": stats.byDay, "BySource": stats.bySource, "KeepDays": s.o.Cfg.KeepDays,
		"From": stats.start.Format(time.DateOnly), "To": now.Format(time.DateOnly), "StartLabel": stats.start.Format("2 Jan 2006"), "EndLabel": now.Format("2 Jan 2006"),
		"Capacity": capacity, "Volume": activityPlot(volumeMetric, period, buckets), "Delay": activityPlot(delayMetric, period, buckets), "Response": activityPlot(responseMetric, period, buckets),
	}})
}

type destinationLine struct {
	store.DestinationStats
	Name, Target string
}

// Hours with a receipt-to-delivery delay of at least this long are marked as delayed.
const slowDelaySeconds = 30

type hourLine struct {
	store.HourStat
	Slow bool
}

// AvgDur is the average time the target took to answer, in milliseconds.
func (l statLine) AvgDur() int64 {
	if l.Delivered == 0 {
		return 0
	}
	return l.DurSum / l.Delivered
}

type periodStats struct {
	start           time.Time
	total           statLine
	byDay, bySource []statLine
	performance     performanceStats
}

// periodStats supplies the same calendar days and delivery counts to the web UI and API.
func (s *Server) periodStats(ctx context.Context, now time.Time, days int) (periodStats, error) {
	start := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location()).AddDate(0, 0, 1-days)
	rows, err := s.o.Store.EventStats(ctx, start, days)
	if err != nil {
		return periodStats{}, err
	}
	total := statLine{Label: "Total"}
	byDay, bySource := map[string]*statLine{}, map[string]*statLine{}
	for _, row := range rows {
		total.add(row)
		if byDay[row.Day] == nil {
			byDay[row.Day] = &statLine{Label: row.Day}
		}
		byDay[row.Day].add(row)
		if bySource[row.Source] == nil {
			bySource[row.Source] = &statLine{Label: row.Source}
		}
		bySource[row.Source].add(row)
	}
	var dayLines, sourceLines []statLine
	for d := 0; d < days; d++ {
		label := start.AddDate(0, 0, days-1-d).Format("2006-01-02")
		line := statLine{Label: label}
		if l := byDay[label]; l != nil {
			line = *l
		}
		dayLines = append(dayLines, line)
	}
	for _, l := range bySource {
		sourceLines = append(sourceLines, *l)
	}
	sort.Slice(sourceLines, func(i, j int) bool { return sourceLines[i].Received > sourceLines[j].Received })
	performance, err := s.performance(ctx, start.Unix(), now.Unix())
	return periodStats{start: start, total: total, byDay: dayLines, bySource: sourceLines, performance: performance}, err
}
