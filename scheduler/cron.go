package scheduler

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule computes the next activation time strictly after the given time.
// Returning the zero time.Time signals that the schedule will not fire again.
type Schedule interface {
	Next(after time.Time) time.Time
}

// IntervalSchedule triggers at a fixed duration interval.
type IntervalSchedule struct {
	interval time.Duration
}

// Every returns a fixed-interval Schedule that fires every d.
// Passing a non-positive duration is validated when the job is added to a Scheduler.
func Every(d time.Duration) IntervalSchedule {
	return IntervalSchedule{interval: d}
}

// Interval returns the configured duration.
func (s IntervalSchedule) Interval() time.Duration {
	return s.interval
}

// Next returns after + interval, or zero time if the interval is non-positive.
func (s IntervalSchedule) Next(after time.Time) time.Time {
	if s.interval <= 0 {
		return time.Time{}
	}
	return after.Add(s.interval)
}

func (s IntervalSchedule) validate() error {
	if s.interval <= 0 {
		return fmt.Errorf("scheduler: interval must be positive, got %v", s.interval)
	}
	return nil
}

// ParseSchedule parses either a Go time.Duration string (e.g. "10s", "250ms")
// or a cron expression / descriptor ("@every 10s", "@hourly", 5-field or 6-field cron).
func ParseSchedule(spec string) (Schedule, error) {
	return ParseScheduleInLocation(spec, nil)
}

// ParseScheduleInLocation parses a duration or cron expression pinned to loc.
func ParseScheduleInLocation(spec string, loc *time.Location) (Schedule, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, fmt.Errorf("scheduler: empty schedule expression")
	}
	if d, err := time.ParseDuration(trimmed); err == nil {
		if d <= 0 {
			return nil, fmt.Errorf("scheduler: duration must be positive, got %v", d)
		}
		return Every(d), nil
	}
	return ParseCronInLocation(trimmed, loc)
}

// CronSchedule represents a parsed 5-field (minute-precision) or 6-field
// (second-precision) cron expression.
type CronSchedule struct {
	seconds     uint64
	minutes     uint64
	hours       uint64
	dom         uint64
	months      uint64
	dow         uint64
	domWildcard bool
	dowWildcard bool
	withSeconds bool
	loc         *time.Location
}

type fieldBounds struct {
	name  string
	min   int
	max   int
	names map[string]int
}

var (
	secondBounds = fieldBounds{name: "second", min: 0, max: 59}
	minuteBounds = fieldBounds{name: "minute", min: 0, max: 59}
	hourBounds   = fieldBounds{name: "hour", min: 0, max: 23}
	domBounds    = fieldBounds{name: "day-of-month", min: 1, max: 31}
	monthBounds  = fieldBounds{
		name: "month",
		min:  1,
		max:  12,
		names: map[string]int{
			"jan": 1, "feb": 2, "mar": 3, "apr": 4,
			"may": 5, "jun": 6, "jul": 7, "aug": 8,
			"sep": 9, "oct": 10, "nov": 11, "dec": 12,
		},
	}
	dowBounds = fieldBounds{
		name: "day-of-week",
		min:  0,
		max:  6,
		names: map[string]int{
			"sun": 0, "mon": 1, "tue": 2, "wed": 3,
			"thu": 4, "fri": 5, "sat": 6,
		},
	}
)

var cronDescriptors = map[string]string{
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
	"@monthly":  "0 0 1 * *",
	"@weekly":   "0 0 * * 0",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@hourly":   "0 * * * *",
}

// ParseCron parses a standard 5-field cron expression (minute hour dom month dow),
// an optional 6-field cron expression with leading seconds (second minute hour dom month dow),
// or predefined descriptors (@yearly, @annually, @monthly, @weekly, @daily, @midnight,
// @hourly, and @every <duration>).
//
// When evaluated via Next(after), times are computed in after.Location().
// Use ParseCronInLocation to pin evaluation to a specific timezone.
func ParseCron(expr string) (Schedule, error) {
	return ParseCronInLocation(expr, nil)
}

// ParseCronInLocation parses a cron expression pinned to loc (nil uses after.Location()).
func ParseCronInLocation(expr string, loc *time.Location) (Schedule, error) {
	trimmed := strings.TrimSpace(expr)
	if trimmed == "" {
		return nil, fmt.Errorf("scheduler: empty cron expression")
	}

	if strings.HasPrefix(trimmed, "@") {
		lower := strings.ToLower(trimmed)
		if strings.HasPrefix(lower, "@every ") {
			durStr := strings.TrimSpace(trimmed[len("@every "):])
			d, err := time.ParseDuration(durStr)
			if err != nil {
				return nil, fmt.Errorf("scheduler: invalid @every duration %q: %w", durStr, err)
			}
			if d <= 0 {
				return nil, fmt.Errorf("scheduler: @every duration must be positive, got %v", d)
			}
			return Every(d), nil
		}
		mapped, ok := cronDescriptors[lower]
		if !ok {
			return nil, fmt.Errorf("scheduler: unknown cron descriptor %q", trimmed)
		}
		trimmed = mapped
	}

	fields := strings.Fields(trimmed)
	var (
		secField, minField, hourField, domField, monField, dowField string
		withSeconds                                                 bool
	)

	switch len(fields) {
	case 5:
		secField = "0"
		minField, hourField, domField, monField, dowField = fields[0], fields[1], fields[2], fields[3], fields[4]
	case 6:
		withSeconds = true
		secField, minField, hourField, domField, monField, dowField = fields[0], fields[1], fields[2], fields[3], fields[4], fields[5]
	default:
		return nil, fmt.Errorf("scheduler: expected 5 or 6 cron fields, got %d in %q", len(fields), expr)
	}

	secs, _, err := parseCronField(secField, secondBounds)
	if err != nil {
		return nil, err
	}
	mins, _, err := parseCronField(minField, minuteBounds)
	if err != nil {
		return nil, err
	}
	hours, _, err := parseCronField(hourField, hourBounds)
	if err != nil {
		return nil, err
	}
	dom, domWild, err := parseCronField(domField, domBounds)
	if err != nil {
		return nil, err
	}
	months, _, err := parseCronField(monField, monthBounds)
	if err != nil {
		return nil, err
	}
	dow, dowWild, err := parseCronField(dowField, dowBounds)
	if err != nil {
		return nil, err
	}

	return &CronSchedule{
		seconds:     secs,
		minutes:     mins,
		hours:       hours,
		dom:         dom,
		months:      months,
		dow:         dow,
		domWildcard: domWild,
		dowWildcard: dowWild,
		withSeconds: withSeconds,
		loc:         loc,
	}, nil
}

func parseCronField(field string, b fieldBounds) (uint64, bool, error) {
	if field == "" {
		return 0, false, fmt.Errorf("scheduler: empty %s field", b.name)
	}
	isWildcard := field == "*" || field == "?"
	var mask uint64

	parts := strings.Split(field, ",")
	for _, part := range parts {
		if part == "" {
			return 0, false, fmt.Errorf("scheduler: empty list element in %s field %q", b.name, field)
		}
		partMask, err := parseCronPart(part, b)
		if err != nil {
			return 0, false, err
		}
		mask |= partMask
	}
	if mask == 0 {
		return 0, false, fmt.Errorf("scheduler: %s field %q matches no values", b.name, field)
	}
	return mask, isWildcard, nil
}

func parseCronPart(part string, b fieldBounds) (uint64, error) {
	step := 1
	rangePart := part

	if slashIdx := strings.IndexByte(part, '/'); slashIdx >= 0 {
		if strings.IndexByte(part[slashIdx+1:], '/') >= 0 {
			return 0, fmt.Errorf("scheduler: invalid step syntax %q in %s field", part, b.name)
		}
		rangePart = part[:slashIdx]
		stepStr := part[slashIdx+1:]
		s, err := strconv.Atoi(stepStr)
		if err != nil || s <= 0 {
			return 0, fmt.Errorf("scheduler: invalid step %q in %s field", stepStr, b.name)
		}
		step = s
	}

	var start, end int
	switch {
	case rangePart == "*" || rangePart == "?":
		start, end = b.min, b.max
	case strings.Contains(rangePart, "-"):
		bounds := strings.Split(rangePart, "-")
		if len(bounds) != 2 {
			return 0, fmt.Errorf("scheduler: invalid range %q in %s field", rangePart, b.name)
		}
		var err error
		start, err = parseCronValue(bounds[0], b)
		if err != nil {
			return 0, err
		}
		end, err = parseCronValue(bounds[1], b)
		if err != nil {
			return 0, err
		}
		// Allow Sunday as 7 at the end of a DOW range (e.g., 5-7 -> Fri, Sat, Sun).
		if b.name == "day-of-week" && end == 0 && bounds[1] == "7" && start > 0 {
			var mask uint64
			for v := start; v <= 6; v += step {
				mask |= 1 << uint(v)
			}
			if (7-start)%step == 0 {
				mask |= 1 << 0
			}
			return mask, nil
		}
		if start > end {
			return 0, fmt.Errorf("scheduler: range start %d > end %d in %s field", start, end, b.name)
		}
	default:
		val, err := parseCronValue(rangePart, b)
		if err != nil {
			return 0, err
		}
		start = val
		if strings.Contains(part, "/") {
			end = b.max
		} else {
			end = val
		}
	}

	var mask uint64
	for v := start; v <= end; v += step {
		mask |= 1 << uint(v)
	}
	return mask, nil
}

func parseCronValue(raw string, b fieldBounds) (int, error) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return 0, fmt.Errorf("scheduler: empty value in %s field", b.name)
	}
	if b.names != nil {
		if v, ok := b.names[lower]; ok {
			return v, nil
		}
	}
	v, err := strconv.Atoi(lower)
	if err != nil {
		return 0, fmt.Errorf("scheduler: invalid value %q in %s field", raw, b.name)
	}
	// Standard cron accepts 7 as Sunday in day-of-week.
	if b.name == "day-of-week" && v == 7 {
		return 0, nil
	}
	if v < b.min || v > b.max {
		return 0, fmt.Errorf("scheduler: value %d out of range [%d, %d] in %s field", v, b.min, b.max, b.name)
	}
	return v, nil
}

// Next returns the next activation time strictly after the given time.
// Returns the zero time.Time if no matching date exists within 8 years (e.g., Feb 30).
func (c *CronSchedule) Next(after time.Time) time.Time {
	origLoc := after.Location()
	evalLoc := c.loc
	if evalLoc == nil {
		evalLoc = origLoc
	}

	t := after.In(evalLoc)
	if c.withSeconds {
		t = t.Add(-time.Duration(t.Nanosecond())).Add(time.Second)
	} else {
		t = t.Add(-time.Duration(t.Second())*time.Second - time.Duration(t.Nanosecond())).Add(time.Minute)
	}

	yearLimit := t.Year() + 8
	for t.Year() <= yearLimit {
		// Match month.
		if c.months&(1<<uint(t.Month())) == 0 {
			curYear, curMonth := t.Year(), t.Month()
			next := time.Date(curYear, curMonth+1, 1, 0, 0, 0, 0, evalLoc)
			for !next.After(t) || (next.Year() == curYear && next.Month() == curMonth) {
				next = next.Add(-time.Duration(next.Minute())*time.Minute - time.Duration(next.Second())*time.Second).Add(time.Hour)
			}
			t = next
			continue
		}

		// Match day (DOM / DOW).
		if !c.dayMatches(t) {
			curYear, curYD := t.Year(), t.YearDay()
			next := time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, evalLoc)
			for !next.After(t) || (next.Year() == curYear && next.YearDay() == curYD) {
				next = next.Add(-time.Duration(next.Minute())*time.Minute - time.Duration(next.Second())*time.Second).Add(time.Hour)
			}
			t = next
			continue
		}

		// Match hour (step monotonically so DST spring-forward/fall-back never loops or rewinds).
		if c.hours&(1<<uint(t.Hour())) == 0 {
			t = t.Add(-time.Duration(t.Minute())*time.Minute - time.Duration(t.Second())*time.Second).Add(time.Hour)
			continue
		}

		// Match minute.
		if c.minutes&(1<<uint(t.Minute())) == 0 {
			t = t.Add(-time.Duration(t.Second()) * time.Second).Add(time.Minute)
			continue
		}

		// Match second.
		if c.seconds&(1<<uint(t.Second())) == 0 {
			t = t.Add(time.Second)
			continue
		}

		return t.In(origLoc)
	}

	return time.Time{}
}

func (c *CronSchedule) dayMatches(t time.Time) bool {
	domMatch := c.dom&(1<<uint(t.Day())) != 0
	dowMatch := c.dow&(1<<uint(t.Weekday())) != 0
	if !c.domWildcard && !c.dowWildcard {
		return domMatch || dowMatch
	}
	return domMatch && dowMatch
}
