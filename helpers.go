package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const TimeFormat = "2006-01-02 15:04:05"

// IsAlnum checks if string contains only ASCII letters or digits (matching PHP ctype_alnum)
func IsAlnum(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

// FormatCoord rounds float to 6 decimal places like (double)sprintf('%0.6f', $val)
func FormatCoord(v float64) float64 {
	s := fmt.Sprintf("%0.6f", v)
	res, _ := strconv.ParseFloat(s, 64)
	return res
}

// ParseTrackerTime parses "YYYY-MM-DD HH:MM:SS" in UTC
func ParseTrackerTime(dt string) (time.Time, bool) {
	return ParseTimeInLocation(dt, time.UTC)
}

// ParseTimeInLocation parses "YYYY-MM-DD HH:MM:SS" in the specified location (defaults to UTC)
func ParseTimeInLocation(dt string, loc *time.Location) (time.Time, bool) {
	dt = strings.TrimSpace(dt)
	if dt == "" || dt == "0000-00-00 00:00:00" {
		return time.Time{}, false
	}
	if loc == nil {
		loc = time.UTC
	}
	t, err := time.ParseInLocation(TimeFormat, dt, loc)
	if err != nil || t.Unix() <= 0 {
		return time.Time{}, false
	}
	return t, true
}

// ConvertUTCToLocation converts a UTC "YYYY-MM-DD HH:MM:SS" string to the target location.
func ConvertUTCToLocation(dt string, loc *time.Location) string {
	if loc == nil || loc == time.UTC {
		return dt
	}
	t, ok := ParseTimeInLocation(dt, time.UTC)
	if !ok {
		return dt
	}
	return t.In(loc).Format(TimeFormat)
}

// Apply1024WeekRollover replicates listener_mod.php GPS week rollover fix (adds 1024 weeks if timestamp is too old)
func Apply1024WeekRollover(dtTracker string, now time.Time) string {
	t, ok := ParseTrackerTime(dtTracker)
	if !ok {
		return dtTracker
	}
	const offsetFailover = 60 * 60
	const weeks1024 = 1024 * 7 * 24 * 60 * 60

	dtTrackerSec := t.Unix()
	nowSec := now.UTC().Unix()

	for dtTrackerSec > 0 && (nowSec-dtTrackerSec) > (weeks1024-offsetFailover) {
		dtTrackerSec += weeks1024
	}
	return time.Unix(dtTrackerSec, 0).UTC().Format(TimeFormat)
}

// ApplySInsertTimeFixes replicates lines 57-79 of server/s_insert.php
// Returns (adjustedDtTracker, shouldSkipCoordinate)
func ApplySInsertTimeFixes(dtTracker string, now time.Time) (string, bool) {
	nowUTC := now.UTC()
	if len(dtTracker) >= 10 {
		yearStr := dtTracker[:4]
		year, err := strconv.Atoi(yearStr)
		curYear := nowUTC.Year()
		if err == nil && (year > curYear+10 || year < curYear-10) {
			if len(dtTracker) >= 19 && dtTracker[5:10] == nowUTC.Format("01-02") {
				dtTracker = fmt.Sprintf("%04d%s", curYear, dtTracker[4:19])
			} else {
				dtTracker = nowUTC.Format(TimeFormat)
			}
		}
	}

	t, ok := ParseTrackerTime(dtTracker)
	if !ok {
		return dtTracker, true
	}

	// check if dt_tracker is one day too far - skip coordinate
	if !t.Before(nowUTC.Add(24 * time.Hour)) {
		return dtTracker, true
	}

	// check if dt_tracker is at least one hour too far - set 0 UTC time
	if !t.Before(nowUTC.Add(1 * time.Hour)) {
		dtTracker = nowUTC.Format(TimeFormat)
	}

	return dtTracker, false
}

var timeAdjRegex = regexp.MustCompile(`([+-])\s*(\d+)\s*(hour|hours|minute|minutes|second|seconds|day|days)`)

// AdjustObjectTime replicates adjustObjectTime($imei, $dt) using gs_objects.time_adj (e.g. "+ 7 hour", "- 30 minutes")
func AdjustObjectTime(dt string, timeAdj string) string {
	timeAdj = strings.TrimSpace(timeAdj)
	if timeAdj == "" {
		return dt
	}
	t, ok := ParseTrackerTime(dt)
	if !ok {
		return dt
	}

	matches := timeAdjRegex.FindAllStringSubmatch(strings.ToLower(timeAdj), -1)
	if len(matches) == 0 {
		return dt
	}

	for _, m := range matches {
		sign := 1
		if m[1] == "-" {
			sign = -1
		}
		val, _ := strconv.Atoi(m[2])
		unit := m[3]
		switch {
		case strings.HasPrefix(unit, "hour"):
			t = t.Add(time.Duration(sign*val) * time.Hour)
		case strings.HasPrefix(unit, "minute"):
			t = t.Add(time.Duration(sign*val) * time.Minute)
		case strings.HasPrefix(unit, "second"):
			t = t.Add(time.Duration(sign*val) * time.Second)
		case strings.HasPrefix(unit, "day"):
			t = t.AddDate(0, 0, sign*val)
		}
	}
	return t.UTC().Format(TimeFormat)
}

// ParamsToArray replicates paramsToArray($params) supporting JSON object, JSON string, or legacy "k=v|k2=v2|" format
func ParamsToArray(raw json.RawMessage) map[string]interface{} {
	result := make(map[string]interface{})
	if len(raw) == 0 {
		return result
	}

	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" || trimmed == "[]" {
		return result
	}

	// Case 1: Already a JSON object {"acc":"1", ...}
	if strings.HasPrefix(trimmed, "{") {
		_ = json.Unmarshal(raw, &result)
		return NormalizeParamsMap(result)
	}

	// Case 2: JSON string containing pipe-separated or JSON encoded params
	var str string
	if err := json.Unmarshal(raw, &str); err == nil {
		return ParseParamsString(str)
	}

	return result
}

func ParseParamsString(s string) map[string]interface{} {
	result := make(map[string]interface{})
	s = strings.TrimSpace(s)
	if s == "" || s == "null" || s == "[]" {
		return result
	}

	if strings.HasSuffix(s, "|") {
		parts := strings.Split(s, "|")
		for i := 0; i < len(parts)-1; i++ {
			kv := strings.SplitN(parts[i], "=", 2)
			if len(kv) == 2 {
				result[kv[0]] = kv[1]
			}
		}
		return NormalizeParamsMap(result)
	}

	_ = json.Unmarshal([]byte(s), &result)
	return NormalizeParamsMap(result)
}

func NormalizeParamsMap(m map[string]interface{}) map[string]interface{} {
	if m == nil {
		return make(map[string]interface{})
	}
	out := make(map[string]interface{}, len(m))
	for k, v := range m {
		switch tv := v.(type) {
		case float64:
			if tv == math.Trunc(tv) {
				out[k] = strconv.FormatInt(int64(tv), 10)
			} else {
				out[k] = strconv.FormatFloat(tv, 'f', -1, 64)
			}
		case bool:
			if tv {
				out[k] = "1"
			} else {
				out[k] = "0"
			}
		case nil:
			out[k] = ""
		default:
			out[k] = fmt.Sprintf("%v", tv)
		}
	}
	return out
}

// MergeParams replicates mergeParams($old, $new)
func MergeParams(oldMap, newMap map[string]interface{}) map[string]interface{} {
	merged := make(map[string]interface{}, len(oldMap)+len(newMap))
	for k, v := range oldMap {
		merged[k] = v
	}
	for k, v := range newMap {
		merged[k] = v
	}
	return merged
}

// ParamsEqual checks if two parameter maps have identical key-values
func ParamsEqual(a, b map[string]interface{}) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || fmt.Sprintf("%v", va) != fmt.Sprintf("%v", vb) {
			return false
		}
	}
	return true
}

// GetLengthBetweenCoordinates replicates getLengthBetweenCoordinates($lat1, $lon1, $lat2, $lon2) in km
func GetLengthBetweenCoordinates(lat1, lon1, lat2, lon2 float64) float64 {
	if lat1 == lat2 && lon1 == lon2 {
		return 0
	}
	deg2rad := func(d float64) float64 { return d * math.Pi / 180.0 }
	rad2deg := func(r float64) float64 { return r * 180.0 / math.Pi }

	theta := lon1 - lon2
	dist := math.Sin(deg2rad(lat1))*math.Sin(deg2rad(lat2)) +
		math.Cos(deg2rad(lat1))*math.Cos(deg2rad(lat2))*math.Cos(deg2rad(theta))
	if dist > 1.0 {
		dist = 1.0
	} else if dist < -1.0 {
		dist = -1.0
	}
	dist = math.Acos(dist)
	dist = rad2deg(dist)
	km := dist * 60 * 1.1515 * 1.609344
	if math.IsNaN(km) || math.IsInf(km, 0) {
		return 0
	}
	s := fmt.Sprintf("%01.6f", km)
	res, _ := strconv.ParseFloat(s, 64)
	return res
}

// GetAngle replicates getAngle($lat1, $lng1, $lat2, $lng2)
func GetAngle(lat1, lng1, lat2, lng2 float64) float64 {
	deg2rad := func(d float64) float64 { return d * math.Pi / 180.0 }
	rad2deg := func(r float64) float64 { return r * 180.0 / math.Pi }

	dLng := deg2rad(lng2) - deg2rad(lng1)
	y := math.Sin(dLng) * math.Cos(deg2rad(lat2))
	x := math.Cos(deg2rad(lat1))*math.Sin(deg2rad(lat2)) -
		math.Sin(deg2rad(lat1))*math.Cos(deg2rad(lat2))*math.Cos(dLng)

	angle := int(rad2deg(math.Atan2(y, x))+360) % 360
	if angle < 0 {
		angle += 360
	}
	return float64(angle)
}

// LocFilter replicates loc_filter($loc, $loc_prev) from server/s_insert.php lines 845-879
func LocFilter(loc LocData, locPrev ObjectRow, filterEnabled bool) bool {
	if !filterEnabled {
		return false
	}

	if loc.Event == "" && ParamsEqual(locPrev.Params, loc.Params) {
		tCur, ok1 := ParseTrackerTime(loc.DtServer)
		tPrev, ok2 := ParseTrackerTime(locPrev.DtServer)
		if !ok1 || !ok2 {
			return false
		}
		dtDiff := math.Abs(float64(tCur.Unix() - tPrev.Unix()))
		if dtDiff < 120 {
			// skip same location
			if locPrev.Lat == loc.Lat && locPrev.Lng == loc.Lng && locPrev.Speed == loc.Speed {
				return true
			}

			// skip drift
			distance := GetLengthBetweenCoordinates(locPrev.Lat, locPrev.Lng, loc.Lat, loc.Lng)
			if dtDiff < 30 && distance < 0.01 && loc.Speed < 3 && locPrev.Speed == 0 {
				return true
			}
		}
	}
	return false
}

var cleanFormulaRegex = regexp.MustCompile(`[^0-9\(\)\+\-\/\*\.]`)

// CalcString safely evaluates simple math expressions like "(x*0.5)+10" matching PHP calcString()
func CalcString(exprStr string) float64 {
	cleaned := cleanFormulaRegex.ReplaceAllString(strings.TrimSpace(exprStr), "")
	if cleaned == "" {
		return 0
	}
	expr, err := parser.ParseExpr(cleaned)
	if err != nil {
		return 0
	}
	val, err := evalAST(expr)
	if err != nil || math.IsNaN(val) || math.IsInf(val, 0) {
		return 0
	}
	return val
}

func evalAST(expr ast.Expr) (float64, error) {
	switch n := expr.(type) {
	case *ast.BasicLit:
		return strconv.ParseFloat(n.Value, 64)
	case *ast.ParenExpr:
		return evalAST(n.X)
	case *ast.UnaryExpr:
		v, err := evalAST(n.X)
		if err != nil {
			return 0, err
		}
		if n.Op == token.SUB {
			return -v, nil
		}
		return v, nil
	case *ast.BinaryExpr:
		left, err := evalAST(n.X)
		if err != nil {
			return 0, err
		}
		right, err := evalAST(n.Y)
		if err != nil {
			return 0, err
		}
		switch n.Op {
		case token.ADD:
			return left + right, nil
		case token.SUB:
			return left - right, nil
		case token.MUL:
			return left * right, nil
		case token.QUO:
			if right == 0 {
				return 0, fmt.Errorf("div by zero")
			}
			return left / right, nil
		}
	}
	return 0, fmt.Errorf("unsupported expression: %v", reflect.TypeOf(expr))
}

type calPoint struct {
	X float64 `json:"x"`
	Y float64 `json:"y"`
}

// GetSensorValue replicates getSensorValue($params, $sensor) from func/fn_common.php
func GetSensorValue(params map[string]interface{}, sensor ObjectSensor) SensorResult {
	var res SensorResult
	res.Value = "0"
	res.ValueNum = 0

	rawStr := "0"
	if v, ok := params[sensor.Param]; ok {
		rawStr = fmt.Sprintf("%v", v)
	}
	paramNum, numErr := strconv.ParseFloat(rawStr, 64)
	isNumeric := numErr == nil

	if sensor.ResultType == "abs" || sensor.ResultType == "rel" || sensor.ResultType == "value" {
		if sensor.Formula != "" {
			formula := strings.ToLower(sensor.Formula)
			valForFormula := "0"
			if isNumeric {
				valForFormula = strconv.FormatFloat(paramNum, 'f', -1, 64)
			}
			formula = strings.ReplaceAll(formula, "x", valForFormula)
			paramNum = CalcString(formula)
			rawStr = strconv.FormatFloat(paramNum, 'f', -1, 64)
		}
	}

	switch sensor.ResultType {
	case "abs", "rel":
		formatted := fmt.Sprintf("%01.3f", paramNum)
		fVal, _ := strconv.ParseFloat(formatted, 64)
		res.Value = formatted
		res.ValueNum = fVal
		res.ValueFull = formatted
	case "logic":
		if paramNum == 1 || rawStr == "1" {
			res.Value = "1"
			res.ValueNum = 1
			res.ValueFull = sensor.Text1
		} else {
			res.Value = rawStr
			res.ValueNum = paramNum
			res.ValueFull = sensor.Text0
		}
	case "value":
		var cal []calPoint
		_ = json.Unmarshal([]byte(sensor.Calibration), &cal)
		if len(cal) >= 2 {
			xArr := make([]float64, len(cal))
			for i, pt := range cal {
				xArr[i] = pt.X
			}
			sort.Float64s(xArr)

			outOfCal := true
			for i := 0; i < len(xArr)-1; i++ {
				xLow := xArr[i]
				xHigh := xArr[i+1]
				if paramNum >= xLow && paramNum <= xHigh {
					var yLow, yHigh float64
					for _, pt := range cal {
						if pt.X == xLow {
							yLow = pt.Y
						}
						if pt.X == xHigh {
							yHigh = pt.Y
						}
					}
					a := paramNum - xLow
					b := xHigh - xLow
					if b != 0 {
						coef := (a / b) * (yHigh - yLow)
						paramNum = yLow + coef
					}
					outOfCal = false
					break
				}
			}
			if outOfCal {
				xLow := xArr[0]
				if paramNum < xLow {
					for _, pt := range cal {
						if pt.X == xLow {
							paramNum = pt.Y
						}
					}
				}
				xHigh := xArr[len(xArr)-1]
				if paramNum > xHigh {
					for _, pt := range cal {
						if pt.X == xHigh {
							paramNum = pt.Y
						}
					}
				}
			}
		}
		formatted := fmt.Sprintf("%01.2f", paramNum)
		fVal, _ := strconv.ParseFloat(formatted, 64)
		res.Value = formatted
		res.ValueNum = fVal
		res.ValueFull = formatted + " " + sensor.Units
	case "string":
		res.Value = rawStr
		res.ValueFull = rawStr
	case "percentage":
		if paramNum > sensor.Lv && paramNum < sensor.Hv && (sensor.Hv-sensor.Lv) != 0 {
			pct := math.Floor(((paramNum - sensor.Lv) / (sensor.Hv - sensor.Lv)) * 100)
			res.ValueNum = pct
			res.Value = strconv.Itoa(int(pct))
		} else if paramNum <= sensor.Lv {
			res.ValueNum = 0
			res.Value = "0"
		} else if paramNum >= sensor.Hv {
			res.ValueNum = 100
			res.Value = "100"
		}
		res.ValueFull = res.Value + " %"
	}

	return res
}

// IsHexString checks if string contains only hexadecimal characters (matching PHP ctype_xdigit)
func IsHexString(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !((r >= '0' && r <= '9') || (r >= 'a' && r <= 'f') || (r >= 'A' && r <= 'F')) {
			return false
		}
	}
	return true
}

// ConvDistanceUnits replicates convDistanceUnits($val, $from, $to) from func/fn_common.php
func ConvDistanceUnits(val float64, from, to string) float64 {
	from = strings.ToLower(strings.TrimSpace(from))
	to = strings.ToLower(strings.TrimSpace(to))
	switch from {
	case "km":
		switch to {
		case "mi":
			return val * 0.621371
		case "nm":
			return val * 0.539957
		}
	case "mi":
		switch to {
		case "km":
			return val * 1.60934
		case "nm":
			return val * 0.868976
		}
	case "nm":
		switch to {
		case "km":
			return val * 1.852
		case "mi":
			return val * 1.15078
		}
	}
	return val
}

// ConvSpeedUnits replicates convSpeedUnits($val, $from, $to) from func/fn_common.php
func ConvSpeedUnits(val float64, from, to string) float64 {
	return math.Floor(ConvDistanceUnits(val, from, to))
}

// ParseUserDistanceUnit extracts the distance unit ("km", "mi", or "nm") from gs_users.units
func ParseUserDistanceUnit(units string) string {
	parts := strings.Split(units, ",")
	if len(parts) > 0 && strings.TrimSpace(parts[0]) != "" {
		return strings.ToLower(strings.TrimSpace(parts[0]))
	}
	return "km"
}

// SpeedUnitLabel returns the standard speed unit label for a distance unit
func SpeedUnitLabel(unitDist string) string {
	switch strings.ToLower(strings.TrimSpace(unitDist)) {
	case "mi":
		return "mph"
	case "nm":
		return "kn"
	default:
		return "kph"
	}
}

// ConvDateToNum strips '-', ':', and ' ' for lexicographical date comparison (matching convDateToNum)
func ConvDateToNum(dt string) string {
	r := strings.NewReplacer("-", "", ":", "", " ", "")
	return r.Replace(dt)
}

// IsDateInRange replicates isDateInRange($dt, $start, $end) from func/fn_common.php
func IsDateInRange(dt, start, end string) bool {
	if start > end {
		return dt > start || dt < end
	}
	return dt > start && dt < end
}

// ApplyUserTimezone applies gs_users.timezone and optional DST to a UTC datetime string
func ApplyUserTimezone(dt, tz, dst, dstStart, dstEnd string) string {
	return ApplyUserTimezoneFromLocation(dt, time.UTC, tz, dst, dstStart, dstEnd)
}

// ApplyUserTimezoneFromLocation converts a datetime string stored in srcLoc back to UTC first,
// then applies gs_users.timezone and optional DST to avoid double-offsetting when TIMEZONE != UTC.
func ApplyUserTimezoneFromLocation(dt string, srcLoc *time.Location, tz, dst, dstStart, dstEnd string) string {
	t, ok := ParseTimeInLocation(dt, srcLoc)
	if !ok {
		return dt
	}
	adjusted := AdjustObjectTime(t.UTC().Format(TimeFormat), tz)
	if strings.EqualFold(strings.TrimSpace(dst), "true") && dstStart != "" && dstEnd != "" {
		if tAdj, ok2 := ParseTrackerTime(adjusted); ok2 {
			dtMD := tAdj.UTC().Format("01-02 15:04:05")
			if IsDateInRange(ConvDateToNum(dtMD), ConvDateToNum(dstStart+":00"), ConvDateToNum(dstEnd+":00")) {
				adjusted = tAdj.Add(1 * time.Hour).UTC().Format(TimeFormat)
			}
		}
	}
	return adjusted
}

// GetTimeDetails replicates getTimeDetails($sec, $show_days) from func/fn_common.php
func GetTimeDetails(sec int64, showDays bool) string {
	if sec < 0 {
		sec = 0
	}
	days := sec / 86400
	rest := sec % 86400
	hours := rest / 3600
	rest1 := rest % 3600
	minutes := rest1 / 60
	seconds := rest1 % 60

	if !showDays {
		hours += days * 24
		days = 0
	}

	var b strings.Builder
	if days > 0 {
		fmt.Fprintf(&b, "%d d ", days)
	}
	if hours > 0 {
		fmt.Fprintf(&b, "%d h ", hours)
	}
	if minutes > 0 {
		fmt.Fprintf(&b, "%d min ", minutes)
	}
	fmt.Fprintf(&b, "%d s", seconds)
	return b.String()
}

// IsPointInPolygon replicates isPointInPolygon($vertices, $lat, $lng) from func/fn_common.php
func IsPointInPolygon(vertices string, lat, lng float64) bool {
	if strings.TrimSpace(vertices) == "" {
		return false
	}
	parts := strings.Split(vertices, ",")
	if len(parts)%2 != 0 {
		parts = parts[:len(parts)-1]
	}
	polySides := len(parts) / 2
	if polySides < 3 {
		return false
	}

	polyX := make([]float64, polySides)
	polyY := make([]float64, polySides)
	for i := 0; i < polySides; i++ {
		y, _ := strconv.ParseFloat(strings.TrimSpace(parts[i*2]), 64)
		x, _ := strconv.ParseFloat(strings.TrimSpace(parts[i*2+1]), 64)
		polyY[i] = y
		polyX[i] = x
	}

	j := polySides - 1
	oddNodes := false
	for i := 0; i < polySides; i++ {
		if (polyY[i] < lat && polyY[j] >= lat) || (polyY[j] < lat && polyY[i] >= lat) {
			if polyX[i]+(lat-polyY[i])/(polyY[j]-polyY[i])*(polyX[j]-polyX[i]) < lng {
				oddNodes = !oddNodes
			}
		}
		j = i
	}
	return oddNodes
}

// IsPointOnLine replicates isPointOnLine($points, $lat, $lng) from func/fn_common.php (returns min distance in km)
func IsPointOnLine(points string, lat, lng float64) float64 {
	if strings.TrimSpace(points) == "" {
		return 99999
	}
	parts := strings.Split(points, ",")
	if len(parts)%2 != 0 {
		parts = parts[:len(parts)-1]
	}
	minDist := 99999.0
	for i := 0; i < len(parts); i += 2 {
		pLat, err1 := strconv.ParseFloat(strings.TrimSpace(parts[i]), 64)
		pLng, err2 := strconv.ParseFloat(strings.TrimSpace(parts[i+1]), 64)
		if err1 != nil || err2 != nil {
			continue
		}
		d := GetLengthBetweenCoordinates(pLat, pLng, lat, lng)
		if d < minDist {
			minDist = d
		}
	}
	return minDist
}
