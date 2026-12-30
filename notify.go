package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/smtp"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type EmailTemplate struct {
	Subject string
	Message string
}

type Notifier struct {
	db         *sql.DB
	cfg        Config
	httpClient *http.Client
}

func NewNotifier(db *sql.DB, cfg Config) *Notifier {
	return &Notifier{
		db:  db,
		cfg: cfg,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			},
		},
	}
}

// loginAuth implements SMTP AUTH LOGIN (supported by many legacy mail servers alongside PLAIN)
type loginAuth struct {
	username, password string
}

func (a *loginAuth) Start(server *smtp.ServerInfo) (string, []byte, error) {
	return "LOGIN", []byte{}, nil
}

func (a *loginAuth) Next(fromServer []byte, more bool) ([]byte, error) {
	if more {
		switch strings.ToLower(strings.TrimSpace(string(fromServer))) {
		case "username:":
			return []byte(a.username), nil
		case "password:":
			return []byte(a.password), nil
		default:
			return nil, errors.New("unexpected SMTP LOGIN challenge: " + string(fromServer))
		}
	}
	return nil, nil
}

// SendEmail replicates sendEmail($email, $subject, $message, $no_reply, $att_name, $att_str) from tools/email.php
func (n *Notifier) SendEmail(toCSV, subject, message string, noReply bool, attName string, attData []byte) (int, error) {
	if !n.cfg.EmailSMTP || n.cfg.EmailSMTPHost == "" {
		return 0, nil
	}

	rawRecipients := strings.Split(toCSV, ",")
	var recipients []string
	for i, r := range rawRecipients {
		if i > 4 {
			break
		}
		addr := strings.TrimSpace(r)
		if addr != "" {
			recipients = append(recipients, addr)
		}
	}
	if len(recipients) == 0 {
		return 0, nil
	}

	fromAddr := n.cfg.EmailFrom
	if noReply && n.cfg.EmailNoReply != "" {
		fromAddr = n.cfg.EmailNoReply
	}
	if fromAddr == "" {
		fromAddr = n.cfg.EmailSMTPUsername
	}

	bodyText := message
	if n.cfg.EmailSignature != "" {
		bodyText += "\r\n\r\n" + n.cfg.EmailSignature
	}
	bodyText = strings.ReplaceAll(bodyText, `\n`, "\n")

	msgBytes := buildMIMEEmail(fromAddr, n.cfg.ServerName, recipients, subject, bodyText, attName, attData)

	addr := net.JoinHostPort(n.cfg.EmailSMTPHost, strconv.Itoa(n.cfg.EmailSMTPPort))
	tlsCfg := &tls.Config{
		ServerName:         n.cfg.EmailSMTPHost,
		InsecureSkipVerify: true,
	}

	var client *smtp.Client
	var err error

	if n.cfg.EmailSMTPSecure == "ssl" {
		dialer := &net.Dialer{Timeout: 15 * time.Second}
		conn, dialErr := tls.DialWithDialer(dialer, "tcp", addr, tlsCfg)
		if dialErr != nil {
			return 0, dialErr
		}
		client, err = smtp.NewClient(conn, n.cfg.EmailSMTPHost)
		if err != nil {
			_ = conn.Close()
			return 0, err
		}
	} else {
		conn, dialErr := net.DialTimeout("tcp", addr, 15*time.Second)
		if dialErr != nil {
			return 0, dialErr
		}
		client, err = smtp.NewClient(conn, n.cfg.EmailSMTPHost)
		if err != nil {
			_ = conn.Close()
			return 0, err
		}
		if n.cfg.EmailSMTPSecure == "tls" {
			if ok, _ := client.Extension("STARTTLS"); ok {
				if err = client.StartTLS(tlsCfg); err != nil {
					_ = client.Close()
					return 0, err
				}
			}
		}
	}
	defer client.Close()

	if n.cfg.EmailSMTPAuth {
		auth := smtp.PlainAuth("", n.cfg.EmailSMTPUsername, n.cfg.EmailSMTPPassword, n.cfg.EmailSMTPHost)
		if err = client.Auth(auth); err != nil {
			// Fallback to LOGIN auth
			if err2 := client.Auth(&loginAuth{n.cfg.EmailSMTPUsername, n.cfg.EmailSMTPPassword}); err2 != nil {
				return 0, err
			}
		}
	}

	if err = client.Mail(fromAddr); err != nil {
		return 0, err
	}
	for _, rcpt := range recipients {
		if err = client.Rcpt(rcpt); err != nil {
			return 0, err
		}
	}

	w, err := client.Data()
	if err != nil {
		return 0, err
	}
	if _, err = w.Write(msgBytes); err != nil {
		return 0, err
	}
	if err = w.Close(); err != nil {
		return 0, err
	}
	_ = client.Quit()
	return len(recipients), nil
}

func buildMIMEEmail(fromAddr, fromName string, to []string, subject, bodyText, attName string, attData []byte) []byte {
	var buf bytes.Buffer
	fromHeader := fromAddr
	if fromName != "" {
		fromHeader = fmt.Sprintf("%s <%s>", mime.QEncoding.Encode("utf-8", fromName), fromAddr)
	}
	fmt.Fprintf(&buf, "From: %s\r\n", fromHeader)
	fmt.Fprintf(&buf, "Reply-To: %s\r\n", fromHeader)
	fmt.Fprintf(&buf, "To: %s\r\n", strings.Join(to, ", "))
	fmt.Fprintf(&buf, "Subject: %s\r\n", mime.QEncoding.Encode("utf-8", subject))
	fmt.Fprintf(&buf, "Date: %s\r\n", time.Now().UTC().Format(time.RFC1123Z))
	fmt.Fprintf(&buf, "MIME-Version: 1.0\r\n")

	if attName == "" {
		fmt.Fprintf(&buf, "Content-Type: text/plain; charset=\"utf-8\"\r\n")
		fmt.Fprintf(&buf, "Content-Transfer-Encoding: 8bit\r\n\r\n")
		buf.WriteString(bodyText)
		return buf.Bytes()
	}

	boundary := fmt.Sprintf("==GoListenerBoundary_%d==", time.Now().UnixNano())
	fmt.Fprintf(&buf, "Content-Type: multipart/mixed; boundary=\"%s\"\r\n\r\n", boundary)

	// Text part
	fmt.Fprintf(&buf, "--%s\r\n", boundary)
	fmt.Fprintf(&buf, "Content-Type: text/plain; charset=\"utf-8\"\r\n")
	fmt.Fprintf(&buf, "Content-Transfer-Encoding: 8bit\r\n\r\n")
	buf.WriteString(bodyText)
	buf.WriteString("\r\n\r\n")

	// Attachment part
	fmt.Fprintf(&buf, "--%s\r\n", boundary)
	fmt.Fprintf(&buf, "Content-Type: application/octet-stream; name=\"%s\"\r\n", attName)
	fmt.Fprintf(&buf, "Content-Transfer-Encoding: base64\r\n")
	fmt.Fprintf(&buf, "Content-Disposition: attachment; filename=\"%s\"\r\n\r\n", attName)

	encoded := base64.StdEncoding.EncodeToString(attData)
	for i := 0; i < len(encoded); i += 76 {
		end := i + 76
		if end > len(encoded) {
			end = len(encoded)
		}
		buf.WriteString(encoded[i:end])
		buf.WriteString("\r\n")
	}
	fmt.Fprintf(&buf, "--%s--\r\n", boundary)
	return buf.Bytes()
}

// SendEmailQueue replicates sendEmailQueue() from tools/email.php
func (n *Notifier) SendEmailQueue(ctx context.Context, email, subject, message string, noReply bool) bool {
	if strings.TrimSpace(email) == "" {
		return false
	}
	nr := ""
	if noReply {
		nr = "1"
	}
	q := `INSERT INTO gs_email_queue (dt_email, email, subject, message, no_reply) VALUES (?, ?, ?, ?, ?)`
	_, err := n.db.ExecContext(ctx, q, time.Now().UTC().Format(TimeFormat), email, subject, message, nr)
	return err == nil
}

// SendWebhookQueue replicates sendWebhookQueue() from tools/webhook.php
func (n *Notifier) SendWebhookQueue(ctx context.Context, webhookURL string) bool {
	if strings.TrimSpace(webhookURL) == "" {
		return false
	}
	q := `INSERT INTO gs_webhook_queue (dt_webhook, webhook_url) VALUES (?, ?)`
	_, err := n.db.ExecContext(ctx, q, time.Now().UTC().Format(TimeFormat), webhookURL)
	return err == nil
}

// SendWebhook replicates sendWebhook() from tools/webhook.php (3s timeout GET)
func (n *Notifier) SendWebhook(ctx context.Context, webhookURL string) bool {
	webhookURL = strings.TrimSpace(webhookURL)
	if webhookURL == "" {
		return false
	}
	reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, webhookURL, nil)
	if err != nil {
		return false
	}
	resp, err := n.httpClient.Do(req)
	if err != nil {
		return false
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return true
}

// SendPushQueue replicates sendPushQueue() from tools/push.php
func (n *Notifier) SendPushQueue(ctx context.Context, identifier, pushType, message string) bool {
	if strings.TrimSpace(identifier) == "" {
		return false
	}
	q := `INSERT INTO gs_push_queue (dt_push, identifier, type, message) VALUES (?, ?, ?, ?)`
	_, err := n.db.ExecContext(ctx, q, time.Now().UTC().Format(TimeFormat), identifier, pushType, message)
	return err == nil
}

// SendSMSHTTPQueue replicates sendSMSHTTPQueue() from tools/sms.php
func (n *Notifier) SendSMSHTTPQueue(ctx context.Context, gatewayURL, filter, number, message string) bool {
	q := `INSERT INTO gs_sms_queue (dt_sms, gateway_url, filter, number, message) VALUES (?, ?, ?, ?, ?)`
	_, err := n.db.ExecContext(ctx, q, time.Now().UTC().Format(TimeFormat), gatewayURL, filter, number, message)
	return err == nil
}

// SendSMSHTTP replicates sendSMSHTTP() from tools/sms.php
func (n *Notifier) SendSMSHTTP(ctx context.Context, gatewayURL, filter, numberCSV, message string) int {
	if gatewayURL == "" || numberCSV == "" || message == "" {
		return 0
	}
	numbers := strings.Split(numberCSV, ",")
	var filters []string
	if strings.TrimSpace(filter) != "" {
		filters = strings.Split(filter, ",")
	}

	sent := 0
	for i, rawNum := range numbers {
		if i > 4 {
			break
		}
		num := strings.TrimSpace(rawNum)
		if num == "" {
			continue
		}
		targetURL := strings.ReplaceAll(gatewayURL, "%NUMBER%", url.QueryEscape(num))
		targetURL = strings.ReplaceAll(targetURL, "%MESSAGE%", url.QueryEscape(message))

		select {
		case <-time.After(1 * time.Second):
		case <-ctx.Done():
			return sent
		}

		doSend := func() {
			reqCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
			if err != nil {
				return
			}
			resp, err := n.httpClient.Do(req)
			if err != nil {
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}

		if len(filters) > 0 {
			for _, f := range filters {
				if f != "" && strings.Contains(num, f) {
					doSend()
				}
			}
		} else {
			doSend()
		}
		sent++
	}
	return sent
}

// SendSMSAPP replicates sendSMSAPP() from tools/sms.php
func (n *Notifier) SendSMSAPP(ctx context.Context, identifier, filter, numberCSV, message string) int {
	if identifier == "" || numberCSV == "" || message == "" {
		return 0
	}
	if len(message) > 160 {
		message = message[:160]
	}
	numbers := strings.Split(numberCSV, ",")
	var filters []string
	if strings.TrimSpace(filter) != "" {
		filters = strings.Split(filter, ",")
	}

	dtSMS := time.Now().UTC().Format(TimeFormat)
	q := `INSERT INTO gs_sms_gateway_app (dt_sms, identifier, number, message) VALUES (?, ?, ?, ?)`
	sent := 0
	for i, rawNum := range numbers {
		if i > 4 {
			break
		}
		num := strings.TrimSpace(rawNum)
		if num == "" {
			continue
		}
		if len(filters) > 0 {
			for _, f := range filters {
				if f != "" && strings.Contains(num, f) {
					_, _ = n.db.ExecContext(ctx, q, dtSMS, identifier, num, message)
				}
			}
		} else {
			_, _ = n.db.ExecContext(ctx, q, dtSMS, identifier, num, message)
		}
		sent++
	}
	return sent
}

// GetDefaultTemplate replicates getDefaultTemplate($name, $language) from func/fn_common.php
func (n *Notifier) GetDefaultTemplate(ctx context.Context, name, language string) EmailTemplate {
	var tpl EmailTemplate
	var subj, msg sql.NullString
	q := `SELECT subject, message FROM gs_templates WHERE name=? AND language=? LIMIT 1`
	err := n.db.QueryRowContext(ctx, q, name, language).Scan(&subj, &msg)
	if err == sql.ErrNoRows && language != "english" {
		err = n.db.QueryRowContext(ctx, q, name, "english").Scan(&subj, &msg)
	}
	if err == nil {
		tpl.Subject = subj.String
		tpl.Message = msg.String
	}
	return tpl
}

// CheckUserUsage replicates checkUserUsage($user_id, $service) from func/fn_common.php
func (n *Notifier) CheckUserUsage(ctx context.Context, userID int, service string) bool {
	if userID <= 0 {
		return false
	}
	var emailLim, smsLim, apiLim sql.NullString
	var emailCnt, smsCnt, apiCnt sql.NullInt64
	q := `SELECT usage_email_daily, usage_sms_daily, usage_api_daily,
	             usage_email_daily_cnt, usage_sms_daily_cnt, usage_api_daily_cnt
	      FROM gs_users WHERE id=? LIMIT 1`
	if err := n.db.QueryRowContext(ctx, q, userID).Scan(&emailLim, &smsLim, &apiLim, &emailCnt, &smsCnt, &apiCnt); err != nil {
		return false
	}

	check := func(limStr string, cnt int64, def int) bool {
		lim := int64(def)
		if strings.TrimSpace(limStr) != "" {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(limStr), 10, 64); err == nil {
				lim = parsed
			}
		}
		return cnt < lim
	}

	switch service {
	case "email":
		return check(emailLim.String, emailCnt.Int64, n.cfg.UsageEmailDaily)
	case "sms":
		return check(smsLim.String, smsCnt.Int64, n.cfg.UsageSMSDaily)
	case "api":
		return check(apiLim.String, apiCnt.Int64, n.cfg.UsageAPIDaily)
	default:
		return false
	}
}

// UpdateUserUsage replicates updateUserUsage($user_id, $login, $email, $sms, $api) from func/fn_common.php
func (n *Notifier) UpdateUserUsage(ctx context.Context, userID, login, email, sms, api int) {
	if userID <= 0 {
		return
	}
	_, _ = n.db.ExecContext(ctx,
		`UPDATE gs_users SET usage_email_daily_cnt=usage_email_daily_cnt+?,
		                     usage_sms_daily_cnt=usage_sms_daily_cnt+?,
		                     usage_api_daily_cnt=usage_api_daily_cnt+?
		 WHERE id=?`,
		email, sms, api, userID,
	)

	var emailCnt, smsCnt, apiCnt sql.NullInt64
	if err := n.db.QueryRowContext(ctx,
		`SELECT usage_email_daily_cnt, usage_sms_daily_cnt, usage_api_daily_cnt FROM gs_users WHERE id=? LIMIT 1`,
		userID,
	).Scan(&emailCnt, &smsCnt, &apiCnt); err != nil {
		return
	}

	date := time.Now().UTC().Format("2006-01-02")
	var usageID int64
	if err := n.db.QueryRowContext(ctx,
		`SELECT usage_id FROM gs_user_usage WHERE user_id=? AND dt_usage=? LIMIT 1`,
		userID, date,
	).Scan(&usageID); err == nil && usageID > 0 {
		_, _ = n.db.ExecContext(ctx,
			`UPDATE gs_user_usage SET login=login+?, email=?, sms=?, api=? WHERE usage_id=?`,
			login, emailCnt.Int64, smsCnt.Int64, apiCnt.Int64, usageID,
		)
	}
}

// ConvUserIDTimezone replicates convUserIDTimezone($user_id, $dt) from func/fn_common.php
func (n *Notifier) ConvUserIDTimezone(ctx context.Context, userID int, dt string) string {
	if _, ok := ParseTrackerTime(dt); !ok {
		return dt
	}
	var tz, dst, dstStart, dstEnd sql.NullString
	q := `SELECT timezone, dst, dst_start, dst_end FROM gs_users WHERE id=? LIMIT 1`
	if err := n.db.QueryRowContext(ctx, q, userID).Scan(&tz, &dst, &dstStart, &dstEnd); err != nil {
		return dt
	}
	return ApplyUserTimezone(dt, tz.String, dst.String, dstStart.String, dstEnd.String)
}

// SendObjectGPRSCommand replicates sendObjectGPRSCommand() from func/fn_common.php
func (n *Notifier) SendObjectGPRSCommand(ctx context.Context, userID int, imei, name, cmdType, cmd string) bool {
	imei = strings.ToUpper(strings.TrimSpace(imei))
	cmdType = strings.ToLower(strings.TrimSpace(cmdType))
	if imei == "" || cmd == "" {
		return false
	}

	switch cmdType {
	case "ascii":
		cmd = strings.ReplaceAll(cmd, "%IMEI%", imei)
		cmd = strings.ReplaceAll(cmd, "%imei%", imei)
	case "hex":
		hexIMEI := imei
		if len(hexIMEI)%2 == 1 {
			hexIMEI = "0" + hexIMEI
		}
		cmd = strings.ToUpper(cmd)
		cmd = strings.ReplaceAll(cmd, "%IMEI%", hexIMEI)
		if !IsHexString(cmd) {
			return false
		}
	default:
		return false
	}

	var count int
	_ = n.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM gs_object_cmd_exec WHERE imei=? AND type=? AND cmd=? AND status='0'`,
		imei, cmdType, cmd,
	).Scan(&count)

	inserted := false
	if count == 0 {
		_, err := n.db.ExecContext(ctx,
			`INSERT INTO gs_object_cmd_exec (user_id, dt_cmd, imei, name, gateway, type, cmd, status)
			 VALUES (?, ?, ?, ?, 'gprs', ?, ?, '0')`,
			userID, time.Now().UTC().Format(TimeFormat), imei, name, cmdType, cmd,
		)
		if err == nil {
			inserted = true
		}
	}

	// Optional external API command dispatch (matching custom s2-httpdocs fn_common.php)
	if n.cfg.URLAPI != "" {
		apiType := "custom"
		if cmd == "engine_stop" {
			apiType = "engineStop"
		} else if cmd == "engine_resume" {
			apiType = "engineResume"
		}
		payload := map[string]interface{}{
			"id":          0,
			"deviceId":    imei,
			"description": "dispatch command",
			"type":        apiType,
			"attributes": map[string]interface{}{
				"data": cmd,
			},
		}
		if b, err := json.Marshal(payload); err == nil {
			cmdURL := strings.TrimRight(n.cfg.URLAPI, "/") + "/commands/send/imei"
			reqCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, cmdURL, bytes.NewReader(b)); err == nil {
				req.Header.Set("Content-Type", "application/json")
				if resp, err := n.httpClient.Do(req); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				} else {
					log.Printf("[WARN] SendObjectGPRSCommand API dispatch IMEI=%s err: %v", imei, err)
				}
			}
		}
	}

	return inserted
}

// SendObjectSMSCommand replicates sendObjectSMSCommand() from func/fn_common.php
func (n *Notifier) SendObjectSMSCommand(ctx context.Context, userID int, imei, name, cmd string) bool {
	imei = strings.ToUpper(strings.TrimSpace(imei))
	if imei == "" || cmd == "" {
		return false
	}
	if !n.CheckUserUsage(ctx, userID, "sms") {
		return false
	}
	cmd = strings.ReplaceAll(cmd, "%IMEI%", imei)
	cmd = strings.ReplaceAll(cmd, "%imei%", imei)

	var smsGW, smsGWType, smsGWURL, smsGWIdn, smsGWServer sql.NullString
	if err := n.db.QueryRowContext(ctx,
		`SELECT sms_gateway, sms_gateway_type, sms_gateway_url, sms_gateway_identifier, sms_gateway_server
		 FROM gs_users WHERE id=? LIMIT 1`,
		userID,
	).Scan(&smsGW, &smsGWType, &smsGWURL, &smsGWIdn, &smsGWServer); err != nil {
		return false
	}

	var simNumber sql.NullString
	_ = n.db.QueryRowContext(ctx, `SELECT sim_number FROM gs_objects WHERE imei=? LIMIT 1`, imei).Scan(&simNumber)
	number := simNumber.String

	sent := 0
	if smsGW.String == "true" {
		if smsGWType.String == "http" {
			sent = n.SendSMSHTTP(ctx, smsGWURL.String, "", number, cmd)
		} else if smsGWType.String == "app" {
			sent = n.SendSMSAPP(ctx, smsGWIdn.String, "", number, cmd)
		}
	} else if smsGWServer.String == "true" && n.cfg.SMSGateway {
		if n.cfg.SMSGatewayType == "http" {
			sent = n.SendSMSHTTP(ctx, n.cfg.SMSGatewayURL, n.cfg.SMSGatewayNumberFilter, number, cmd)
		} else if n.cfg.SMSGatewayType == "app" {
			sent = n.SendSMSAPP(ctx, n.cfg.SMSGatewayIdentifier, n.cfg.SMSGatewayNumberFilter, number, cmd)
		}
	}

	if sent > 0 {
		_, _ = n.db.ExecContext(ctx,
			`INSERT INTO gs_object_cmd_exec (user_id, dt_cmd, imei, name, gateway, type, cmd, status)
			 VALUES (?, ?, ?, ?, 'sms', 'ascii', ?, '1')`,
			userID, time.Now().UTC().Format(TimeFormat), imei, name, cmd,
		)
		n.UpdateUserUsage(ctx, userID, 0, 0, 1, 0)
		return true
	}
	return false
}
