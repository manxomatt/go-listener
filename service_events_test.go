package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestPointInPolygonAndLine(t *testing.T) {
	// Square polygon around Jakarta (-6.21 to -6.19, 106.80 to 106.82)
	verts := "-6.21,106.80,-6.21,106.82,-6.19,106.82,-6.19,106.80"
	if !IsPointInPolygon(verts, -6.20, 106.81) {
		t.Fatalf("expected point inside polygon")
	}
	if IsPointInPolygon(verts, -6.25, 106.81) {
		t.Fatalf("expected point outside polygon")
	}

	line := "-6.200000,106.816666,-6.210000,106.816666"
	d := IsPointOnLine(line, -6.200000, 106.816666)
	if d != 0 {
		t.Fatalf("expected 0 km on vertex, got %f", d)
	}
	dFar := IsPointOnLine(line, -6.201000, 106.816666)
	if dFar <= 0.10 || dFar >= 0.12 {
		t.Fatalf("expected ~0.111 km, got %f", dFar)
	}
}

func TestUnitConversionsAndTimeDetails(t *testing.T) {
	if got := ConvSpeedUnits(100, "km", "mi"); got != 62 {
		t.Fatalf("expected 62 mph, got %v", got)
	}
	if got := ConvSpeedUnits(100, "km", "nm"); got != 53 {
		t.Fatalf("expected 53 kn, got %v", got)
	}
	if got := GetTimeDetails(3665, false); got != "1 h 1 min 5 s" {
		t.Fatalf("unexpected time details: %q", got)
	}
	if got := GetTimeDetails(90061, true); got != "1 d 1 h 1 min 1 s" {
		t.Fatalf("unexpected time details with days: %q", got)
	}
}

func TestApplyUserTimezoneAndDST(t *testing.T) {
	got := ApplyUserTimezone("2026-06-15 10:00:00", "+ 7 hour", "false", "", "")
	if got != "2026-06-15 17:00:00" {
		t.Fatalf("expected 2026-06-15 17:00:00, got %s", got)
	}

	gotDST := ApplyUserTimezone("2026-06-15 10:00:00", "+ 1 hour", "true", "03-29 02:00", "10-25 03:00")
	if gotDST != "2026-06-15 12:00:00" {
		t.Fatalf("expected 2026-06-15 12:00:00 with DST, got %s", gotDST)
	}
}

func TestEventWeekDaysAndDayTime(t *testing.T) {
	// 2026-12-30 is Wednesday (weekday 3: Sun=0, Mon=1, Tue=2, Wed=3)
	if !CheckEventWeekDays("2026-12-30 12:00:00", "false,false,false,true,false,false,false") {
		t.Fatalf("expected Wednesday to match")
	}
	if CheckEventWeekDays("2026-12-30 12:00:00", "true,true,true,false,true,true,true") {
		t.Fatalf("expected Wednesday NOT to match")
	}

	dayTime := `{"dt":true,"wed":true,"wed_from":"08:00","wed_to":"18:00"}`
	if !CheckEventDayTime("2026-12-30 12:00:00", dayTime) {
		t.Fatalf("expected 12:00 inside 08:00-18:00")
	}
	if CheckEventDayTime("2026-12-30 20:00:00", dayTime) {
		t.Fatalf("expected 20:00 outside 08:00-18:00")
	}

	overnight := `{"dt":true,"wed":true,"wed_from":"22:00","wed_to":"06:00"}`
	if !CheckEventDayTime("2026-12-30 23:30:00", overnight) {
		t.Fatalf("expected 23:30 inside overnight 22:00-06:00")
	}
	if !CheckEventDayTime("2026-12-30 03:00:00", overnight) {
		t.Fatalf("expected 03:00 inside overnight 22:00-06:00")
	}
	if CheckEventDayTime("2026-12-30 12:00:00", overnight) {
		t.Fatalf("expected 12:00 outside overnight 22:00-06:00")
	}
}

func TestCompareConditionAndTrackerMatch(t *testing.T) {
	if !compareCondition("eq", "1", "1", "", false) {
		t.Fatalf("expected eq 1 == 1")
	}
	if !compareCondition("gr", "85", "80", "", false) {
		t.Fatalf("expected gr 85 > 80")
	}
	if !compareCondition("lw", "10", "20", "", false) {
		t.Fatalf("expected lw 10 < 20")
	}
	if !compareCondition("grp", "150", "20%", "100", true) {
		t.Fatalf("expected grp +50%% > 20%%")
	}
	if !compareCondition("lwp", "70", "20%", "100", true) {
		t.Fatalf("expected lwp -30%% > 20%%")
	}

	if !isTrackerEventMatch("gpsantcut", "gpscut") {
		t.Fatalf("expected gpsantcut to match gpscut")
	}
	if !isTrackerEventMatch("dtc", "dtc:P0100,P0200") {
		t.Fatalf("expected dtc to match dtc:P0100,P0200")
	}
	if isTrackerEventMatch("sos", "tow") {
		t.Fatalf("expected sos not to match tow")
	}
}

func TestServiceHandlerAuth(t *testing.T) {
	cfg := Config{HWKey: "SECRET_HW_KEY"}
	sh := NewServiceHandler(nil, cfg, NewNotifier(nil, cfg), nil)

	// Invalid key
	reqBad := httptest.NewRequest(http.MethodPost, "/server/s_service.php", bytes.NewBufferString(`{"key":"WRONG","op":"service_1min"}`))
	recBad := httptest.NewRecorder()
	sh.ServeHTTP(recBad, reqBad)
	if recBad.Body.String() != "Incorrect hardware key." {
		t.Fatalf("expected Incorrect hardware key., got %q", recBad.Body.String())
	}

	// Valid key with noop op (JSON) -> returns OK
	reqOK := httptest.NewRequest(http.MethodPost, "/server/s_service.php", bytes.NewBufferString(`{"key":"SECRET_HW_KEY","op":"ping_noop"}`))
	recOK := httptest.NewRecorder()
	sh.ServeHTTP(recOK, reqOK)
	if recOK.Body.String() != "OK" {
		t.Fatalf("expected OK, got %q", recOK.Body.String())
	}

	// Valid key with form-urlencoded body (standard PHP $_POST from GPS-Server.exe) -> returns OK
	reqForm := httptest.NewRequest(http.MethodPost, "/server/s_service.php", bytes.NewBufferString(`key=SECRET_HW_KEY&op=ping_noop`))
	reqForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	recForm := httptest.NewRecorder()
	sh.ServeHTTP(recForm, reqForm)
	if recForm.Body.String() != "OK" {
		t.Fatalf("expected OK for form-urlencoded POST, got %q", recForm.Body.String())
	}
}

func TestBuildMIMEEmail(t *testing.T) {
	plain := string(buildMIMEEmail("from@example.com", "GSI S2", []string{"a@example.com"}, "Hello", "Body text", "", nil))
	if !strings.Contains(plain, "Content-Type: text/plain") || !strings.Contains(plain, "Body text") {
		t.Fatalf("unexpected plain MIME email: %s", plain)
	}

	withAtt := string(buildMIMEEmail("from@example.com", "GSI S2", []string{"a@example.com"}, "Backup", "See attached", "database_backup.sql", []byte("SELECT 1;")))
	if !strings.Contains(withAtt, "multipart/mixed") || !strings.Contains(withAtt, "database_backup.sql") {
		t.Fatalf("unexpected attachment MIME email: %s", withAtt)
	}
}

func TestParseTimezoneAndConversion(t *testing.T) {
	cases := []struct {
		input      string
		wantOffset int
		wantErr    bool
	}{
		{"", 0, false},
		{"UTC", 0, false},
		{"Asia/Jakarta", 7 * 3600, false},
		{"Asia/Makassar", 8 * 3600, false},
		{"Asia/Jayapura", 9 * 3600, false},
		{"UTC+7", 7 * 3600, false},
		{"UTC+07:00", 7 * 3600, false},
		{"+07:00", 7 * 3600, false},
		{"+7", 7 * 3600, false},
		{"GMT-5", -5 * 3600, false},
		{"UTC+5:30", 5*3600 + 30*60, false},
		{"Invalid/Zone", 0, true},
		{"UTC+20", 0, true},
	}

	ref, _ := ParseTrackerTime("2026-06-15 10:00:00")
	for _, tc := range cases {
		loc, err := ParseTimezone(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("ParseTimezone(%q): expected error, got nil", tc.input)
			}
			continue
		}
		if err != nil {
			t.Fatalf("ParseTimezone(%q): unexpected error: %v", tc.input, err)
		}
		_, gotOffset := ref.In(loc).Zone()
		if gotOffset != tc.wantOffset {
			t.Fatalf("ParseTimezone(%q): expected offset %d, got %d", tc.input, tc.wantOffset, gotOffset)
		}
	}

	wib, err := ParseTimezone("Asia/Jakarta")
	if err != nil {
		t.Fatalf("unexpected error loading Asia/Jakarta: %v", err)
	}
	if got := ConvertUTCToLocation("2026-06-15 10:00:00", wib); got != "2026-06-15 17:00:00" {
		t.Fatalf("expected 2026-06-15 17:00:00, got %s", got)
	}

	// Ensure ApplyUserTimezoneFromLocation does NOT double-offset when stored time is already WIB
	gotSame := ApplyUserTimezoneFromLocation("2026-06-15 17:00:00", wib, "+ 7 hour", "false", "", "")
	if gotSame != "2026-06-15 17:00:00" {
		t.Fatalf("expected no double-offset (2026-06-15 17:00:00), got %s", gotSame)
	}
	gotWITA := ApplyUserTimezoneFromLocation("2026-06-15 17:00:00", wib, "+ 8 hour", "false", "", "")
	if gotWITA != "2026-06-15 18:00:00" {
		t.Fatalf("expected WITA 2026-06-15 18:00:00, got %s", gotWITA)
	}
}
