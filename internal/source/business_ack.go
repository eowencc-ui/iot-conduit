package source

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"iot-hub/internal/config"
	"iot-hub/internal/model"
)

const (
	businessAckQueueCap           = 4096
	businessAckPublishConcurrency = 32
	maxReplySegmentBytes          = 128
)

type businessAckProductLookup interface {
	ResolveProduct(productID, protocol, tableName string) *model.Product
}

type businessAckPublishFunc func(topic string, qos int, payload []byte) error

type businessAckItem struct {
	deviceID     string
	replyTopic   string
	msgID        string
	ingestStatus string
	persisted    bool
	outboxQueued bool
	deadLetter   bool
	dedup        bool
}

type businessAckBatchKey struct {
	deviceID     string
	replyTopic   string
	msgID        string
	ingestStatus string
	persisted    bool
	outboxQueued bool
	deadLetter   bool
}

type businessAckBatch struct {
	key          businessAckBatchKey
	deadline     time.Time
	msgIDs       []string
	seenMsgIDs   map[string]bool
	dedupMsgIDs  map[string]bool
	ingestStatus string
	persisted    bool
	outboxQueued bool
	deadLetter   bool
}

type businessAckSinglePayload struct {
	ID           string   `json:"id,omitempty"`
	Code         int      `json:"code,omitempty"`
	MsgID        string   `json:"msg_id"`
	Acked        []string `json:"acked"`
	Status       string   `json:"status"`
	IngestStatus string   `json:"ingest_status"`
	Persisted    bool     `json:"persisted"`
	OutboxQueued bool     `json:"outbox_queued"`
	DeadLetter   bool     `json:"dead_letter,omitempty"`
	Dedup        bool     `json:"dedup"`
	ServerTS     int64    `json:"server_ts"`
}

type businessAckBatchPayload struct {
	Code         int      `json:"code,omitempty"`
	Acked        []string `json:"acked"`
	Count        int      `json:"count"`
	Status       string   `json:"status"`
	IngestStatus string   `json:"ingest_status"`
	Persisted    bool     `json:"persisted"`
	OutboxQueued bool     `json:"outbox_queued"`
	DeadLetter   bool     `json:"dead_letter,omitempty"`
	ServerTS     int64    `json:"server_ts"`
}

// BusinessAckDispatcher asynchronously micro-batches and publishes Stage 2 commit-bound
// downstream Business ACKs back to MQTT devices without blocking ingestion or WAL replay.
type BusinessAckDispatcher struct {
	globalEnabled bool
	productSet    map[string]bool
	batchWindow   time.Duration
	maxBatch      int
	qos           int

	lookup    businessAckProductLookup
	publishFn businessAckPublishFunc

	ch      chan businessAckItem
	pubSem  chan struct{}
	pubWG   sync.WaitGroup
	stopped atomic.Bool

	sentTotal         atomic.Int64
	ackedEventsTotal  atomic.Int64
	batchFlushesTotal atomic.Int64
	dedupAckedTotal   atomic.Int64
	failedTotal       atomic.Int64
	droppedTotal      atomic.Int64
}

// NewBusinessAckDispatcher constructs a bounded BusinessAckDispatcher from Config.
func NewBusinessAckDispatcher(cfg *config.Config, lookup businessAckProductLookup, publishFn businessAckPublishFunc) *BusinessAckDispatcher {
	batchWindow := 50 * time.Millisecond
	maxBatch := 100
	qos := 0
	globalEnabled := false
	productSet := make(map[string]bool)

	if cfg != nil {
		globalEnabled = cfg.BusinessAckEnabled
		for _, raw := range cfg.BusinessAckProducts {
			item := strings.TrimSpace(raw)
			if item == "" {
				continue
			}
			if item == "*" {
				globalEnabled = true
				continue
			}
			productSet[item] = true
		}
		if cfg.BusinessAckBatchWindow >= 0 {
			batchWindow = cfg.BusinessAckBatchWindow
		}
		if cfg.BusinessAckMaxBatch > 0 {
			maxBatch = cfg.BusinessAckMaxBatch
		}
		if maxBatch < 1 {
			maxBatch = 1
		} else if maxBatch > 1000 {
			maxBatch = 1000
		}
		if cfg.BusinessAckQoS >= 1 {
			qos = 1
		}
	}

	return &BusinessAckDispatcher{
		globalEnabled: globalEnabled,
		productSet:    productSet,
		batchWindow:   batchWindow,
		maxBatch:      maxBatch,
		qos:           qos,
		lookup:        lookup,
		publishFn:     publishFn,
		ch:            make(chan businessAckItem, businessAckQueueCap),
		pubSem:        make(chan struct{}, businessAckPublishConcurrency),
	}
}

// Stats returns a point-in-time snapshot of Business ACK configuration and counters.
func (d *BusinessAckDispatcher) Stats() model.BusinessAckStatus {
	if d == nil {
		return model.BusinessAckStatus{}
	}
	return model.BusinessAckStatus{
		Enabled:           d.globalEnabled,
		BatchWindowMs:     d.batchWindow.Milliseconds(),
		QoS:               d.qos,
		SentTotal:         d.sentTotal.Load(),
		AckedEventsTotal:  d.ackedEventsTotal.Load(),
		BatchFlushesTotal: d.batchFlushesTotal.Load(),
		DedupAckedTotal:   d.dedupAckedTotal.Load(),
		FailedTotal:       d.failedTotal.Load(),
		DroppedTotal:      d.droppedTotal.Load(),
	}
}

type ackCallAgg struct {
	deviceID      string
	replyTopic    string
	msgID         string
	count         int
	dedupCount    int
	anyFailed     bool
	anyDeadLetter bool
	anyPersisted  bool
	anyOutboxQ    bool
	allShadowOnly bool
	firstStatus   string
	allSameStatus bool
}

// EnqueueEvents filters committed events for Business ACK eligibility and submits them non-blockingly.
func (d *BusinessAckDispatcher) EnqueueEvents(events []model.TelemetryEvent, res model.IngestResult) {
	if d == nil || len(events) == 0 {
		return
	}

	hasPerEvent := len(res.PerEvent) == len(events)
	var fbStatus string
	var fbPersisted, fbOutboxQ, fbDeadLetter, fbDedup bool
	if !hasPerEvent {
		if isFailedIngestStatus(res.Status) {
			return
		}
		fbStatus, fbPersisted, fbOutboxQ, fbDeadLetter, fbDedup = summarizeIngestOutcome(res)
	}

	aggMap := make(map[string]*ackCallAgg, len(events))
	order := make([]string, 0, len(events))

	for i, ev := range events {
		msgID := strings.TrimSpace(ev.MsgID)
		if msgID == "" {
			continue
		}
		if isAllowedInternalReplyTopic(restoreOneNETTopic(strings.TrimSpace(ev.Topic))) {
			continue
		}
		if !d.isEligible(ev) {
			continue
		}
		replyTopic := resolveBusinessAckTopic(ev)
		if replyTopic == "" {
			continue
		}

		var evStatus string
		var evPersisted, evOutboxQ, evDeadLetter, evDedup bool
		if hasPerEvent {
			eo := res.PerEvent[i]
			evStatus = strings.TrimSpace(eo.Status)
			evPersisted = eo.Persisted
			evOutboxQ = eo.OutboxQueued
			evDeadLetter = eo.OutboxDeadLetter
			evDedup = eo.Dedup
			if evStatus == "" {
				evStatus = deriveStatusFromFlags(evPersisted, evOutboxQ, evDeadLetter)
			}
		} else {
			evStatus = fbStatus
			evPersisted = fbPersisted
			evOutboxQ = fbOutboxQ
			evDeadLetter = fbDeadLetter
			evDedup = fbDedup
		}

		callKey := ev.DeviceID + "\x00" + replyTopic + "\x00" + msgID
		agg, exists := aggMap[callKey]
		if !exists {
			agg = &ackCallAgg{
				deviceID:      ev.DeviceID,
				replyTopic:    replyTopic,
				msgID:         msgID,
				allShadowOnly: true,
				firstStatus:   evStatus,
				allSameStatus: true,
			}
			aggMap[callKey] = agg
			order = append(order, callKey)
		}
		agg.count++
		if evDedup {
			agg.dedupCount++
		}
		if isFailedIngestStatus(evStatus) {
			agg.anyFailed = true
		}
		if evDeadLetter || evStatus == "dead_letter" {
			agg.anyDeadLetter = true
		}
		if evPersisted {
			agg.anyPersisted = true
		}
		if evOutboxQ {
			agg.anyOutboxQ = true
		}
		if evStatus != "shadow_only" || evPersisted || evOutboxQ || evDeadLetter {
			agg.allShadowOnly = false
		}
		if evStatus != agg.firstStatus {
			agg.allSameStatus = false
		}
	}

	for _, callKey := range order {
		agg := aggMap[callKey]
		if agg.anyFailed {
			continue
		}

		var ingestStatus string
		var persisted, outboxQueued, deadLetter bool
		if agg.anyDeadLetter {
			ingestStatus = "dead_letter"
			persisted = false
			outboxQueued = false
			deadLetter = true
		} else {
			persisted = agg.anyPersisted
			outboxQueued = agg.anyOutboxQ
			deadLetter = false
			switch {
			case agg.allShadowOnly:
				ingestStatus = "shadow_only"
			case agg.allSameStatus && agg.firstStatus != "":
				ingestStatus = agg.firstStatus
			default:
				ingestStatus = deriveStatusFromFlags(persisted, outboxQueued, false)
			}
		}

		item := businessAckItem{
			deviceID:     agg.deviceID,
			replyTopic:   agg.replyTopic,
			msgID:        agg.msgID,
			ingestStatus: ingestStatus,
			persisted:    persisted,
			outboxQueued: outboxQueued,
			deadLetter:   deadLetter,
			dedup:        agg.count > 0 && agg.dedupCount == agg.count,
		}
		if d.stopped.Load() {
			d.droppedTotal.Add(1)
			continue
		}
		select {
		case d.ch <- item:
		default:
			d.droppedTotal.Add(1)
		}
	}
}

func isFailedIngestStatus(status string) bool {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "error", "rejected", "timeout":
		return true
	default:
		return false
	}
}

func deriveStatusFromFlags(persisted, outboxQueued, deadLetter bool) string {
	switch {
	case deadLetter && !persisted && !outboxQueued:
		return "dead_letter"
	case persisted && outboxQueued:
		return "persisted_and_routed"
	case persisted:
		return "persisted"
	case outboxQueued:
		return "routed"
	default:
		return "shadow_only"
	}
}

func (d *BusinessAckDispatcher) isEligible(ev model.TelemetryEvent) bool {
	if d.globalEnabled {
		return true
	}
	if pid := strings.TrimSpace(ev.ProductID); pid != "" && d.productSet[pid] {
		return true
	}
	if d.lookup != nil {
		if prod := d.lookup.ResolveProduct(ev.ProductID, ev.Protocol, ev.TableName); prod != nil {
			if prod.BusinessAckEnabled {
				return true
			}
			if pid := strings.TrimSpace(prod.ID); pid != "" && d.productSet[pid] {
				return true
			}
		}
	}
	return false
}

func summarizeIngestOutcome(res model.IngestResult) (ingestStatus string, persisted bool, outboxQueued bool, deadLetter bool, dedup bool) {
	ingestStatus = strings.TrimSpace(res.Status)
	dedup = res.DedupSkipped > 0
	if ingestStatus == "shadow_only" {
		return "shadow_only", false, false, false, dedup
	}
	if ingestStatus == "dead_letter" || (res.OutboxDeadLetter > 0 && res.OutboxQueued == 0 && !res.LocalPGPersisted && res.Persisted == 0) {
		return "dead_letter", false, false, true, dedup
	}
	persisted = res.LocalPGPersisted || res.Persisted > 0
	outboxQueued = res.OutboxQueued > 0 || (res.Routed > 0 && res.OutboxDeadLetter == 0)
	deadLetter = res.OutboxDeadLetter > 0
	if ingestStatus == "" {
		switch {
		case persisted && outboxQueued:
			ingestStatus = "persisted_and_routed"
		case persisted:
			ingestStatus = "persisted"
		case outboxQueued:
			ingestStatus = "routed"
		default:
			ingestStatus = "ok"
		}
	}
	return ingestStatus, persisted, outboxQueued, deadLetter, dedup
}

// Run drains the bounded ACK queue, coalesces per-(device_id, reply_topic) micro-batches,
// and flushes all remaining pending batches cleanly when ctx is canceled.
func (d *BusinessAckDispatcher) Run(ctx context.Context) {
	if d == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}

	pending := make(map[businessAckBatchKey]*businessAckBatch)
	var order []businessAckBatchKey

	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timerActive := false

	resetTimer := func() {
		if timerActive {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timerActive = false
		}
		for len(order) > 0 {
			head := order[0]
			b, ok := pending[head]
			if !ok {
				order = order[1:]
				continue
			}
			wait := time.Until(b.deadline)
			if wait < 0 {
				wait = 0
			}
			timer.Reset(wait)
			timerActive = true
			return
		}
		if len(order) == 0 {
			order = order[:0]
		}
	}

	handleItem := func(item businessAckItem) {
		perID := requiresPerMsgIDReply(item.replyTopic)
		batchMsgID := ""
		if perID {
			batchMsgID = item.msgID
		}
		key := businessAckBatchKey{
			deviceID:     item.deviceID,
			replyTopic:   item.replyTopic,
			msgID:        batchMsgID,
			ingestStatus: item.ingestStatus,
			persisted:    item.persisted,
			outboxQueued: item.outboxQueued,
			deadLetter:   item.deadLetter,
		}
		// 1:1 cloud protocol replies (/sys/, $sys/, $oc/) cannot coalesce across msg_id,
		// so bypass d.batchWindow and flush immediately.
		if d.batchWindow <= 0 || perID {
			if existing, ok := pending[key]; ok {
				delete(pending, key)
				d.flushBatch(existing)
			}
			single := newBusinessAckBatch(key, time.Now())
			single.add(item)
			d.flushBatch(single)
			return
		}

		b, ok := pending[key]
		if !ok {
			b = newBusinessAckBatch(key, time.Now().Add(d.batchWindow))
			pending[key] = b
			order = append(order, key)
		}
		b.add(item)
		if len(b.msgIDs) >= d.maxBatch {
			delete(pending, key)
			d.flushBatch(b)
		}
		resetTimer()
	}

	flushExpired := func(now time.Time) {
		for len(order) > 0 {
			head := order[0]
			b, ok := pending[head]
			if !ok {
				order = order[1:]
				continue
			}
			if b.deadline.After(now) {
				break
			}
			delete(pending, head)
			order = order[1:]
			d.flushBatch(b)
		}
		resetTimer()
	}

	for {
		select {
		case <-ctx.Done():
			d.stopped.Store(true)
			if timerActive && !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		drainQueue:
			for {
				select {
				case item := <-d.ch:
					handleItem(item)
				default:
					break drainQueue
				}
			}
			for _, key := range order {
				if b, ok := pending[key]; ok {
					delete(pending, key)
					d.flushBatch(b)
				}
			}
			for key, b := range pending {
				delete(pending, key)
				d.flushBatch(b)
			}
			d.pubWG.Wait()
			return

		case item := <-d.ch:
			handleItem(item)

		case <-timer.C:
			timerActive = false
			flushExpired(time.Now())
		}
	}
}

func newBusinessAckBatch(key businessAckBatchKey, deadline time.Time) *businessAckBatch {
	return &businessAckBatch{
		key:          key,
		deadline:     deadline,
		seenMsgIDs:   make(map[string]bool, 4),
		dedupMsgIDs:  make(map[string]bool, 4),
		ingestStatus: key.ingestStatus,
		persisted:    key.persisted,
		outboxQueued: key.outboxQueued,
		deadLetter:   key.deadLetter,
	}
}

func (b *businessAckBatch) add(item businessAckItem) {
	if !b.seenMsgIDs[item.msgID] {
		b.seenMsgIDs[item.msgID] = true
		b.msgIDs = append(b.msgIDs, item.msgID)
	}
	if item.dedup {
		b.dedupMsgIDs[item.msgID] = true
	}
}

func (d *BusinessAckDispatcher) flushBatch(b *businessAckBatch) {
	if b == nil || len(b.msgIDs) == 0 {
		return
	}
	d.batchFlushesTotal.Add(1)
	if d.publishFn == nil {
		d.failedTotal.Add(1)
		return
	}

	status := "ok"
	switch {
	case b.deadLetter || b.ingestStatus == "dead_letter":
		status = "dead_letter"
	case b.ingestStatus == "shadow_only" && !b.persisted && !b.outboxQueued:
		status = "shadow_only"
	}
	ingestStatus := b.ingestStatus
	if ingestStatus == "" {
		ingestStatus = status
	}
	isAliyunOrOneNET := strings.HasPrefix(b.key.replyTopic, "/sys/") || strings.HasPrefix(b.key.replyTopic, "$sys/")
	isHuawei := strings.HasPrefix(b.key.replyTopic, "$oc/")
	nowMs := time.Now().UnixMilli()

	var raw []byte
	var err error
	if len(b.msgIDs) == 1 {
		msgID := b.msgIDs[0]
		p := businessAckSinglePayload{
			MsgID:        msgID,
			Acked:        b.msgIDs,
			Status:       status,
			IngestStatus: ingestStatus,
			Persisted:    b.persisted,
			OutboxQueued: b.outboxQueued,
			DeadLetter:   b.deadLetter,
			Dedup:        b.dedupMsgIDs[msgID],
			ServerTS:     nowMs,
		}
		if isAliyunOrOneNET {
			p.ID = msgID
			p.Code = 200
		} else if isHuawei {
			p.ID = msgID
		}
		raw, err = json.Marshal(p)
	} else {
		p := businessAckBatchPayload{
			Acked:        b.msgIDs,
			Count:        len(b.msgIDs),
			Status:       status,
			IngestStatus: ingestStatus,
			Persisted:    b.persisted,
			OutboxQueued: b.outboxQueued,
			DeadLetter:   b.deadLetter,
			ServerTS:     nowMs,
		}
		if isAliyunOrOneNET {
			p.Code = 200
		}
		raw, err = json.Marshal(p)
	}
	if err != nil {
		d.failedTotal.Add(1)
		slog.Warn("marshal business ack failed", "device_id", b.key.deviceID, "topic", b.key.replyTopic, "err", err)
		return
	}

	topic := b.key.replyTopic
	deviceID := b.key.deviceID
	qos := d.qos
	msgCount := len(b.msgIDs)
	dedupCount := len(b.dedupMsgIDs)
	publishOne := func() {
		if pubErr := d.publishFn(topic, qos, raw); pubErr != nil {
			d.failedTotal.Add(1)
			slog.Debug("publish business ack failed", "device_id", deviceID, "topic", topic, "err", pubErr)
			return
		}
		d.sentTotal.Add(1)
		d.ackedEventsTotal.Add(int64(msgCount))
		if dedupCount > 0 {
			d.dedupAckedTotal.Add(int64(dedupCount))
		}
	}

	if d.pubSem == nil {
		publishOne()
		return
	}
	d.pubSem <- struct{}{}
	d.pubWG.Add(1)
	go func() {
		defer func() {
			<-d.pubSem
			d.pubWG.Done()
		}()
		publishOne()
	}()
}

// resolveBusinessAckTopic resolves the protocol-native downstream Business ACK topic,
// aligned 100% with isAllowedInternalReplyTopic.
func resolveBusinessAckTopic(ev model.TelemetryEvent) string {
	topic := restoreOneNETTopic(strings.TrimSpace(ev.Topic))
	devID := sanitizeReplySegment(ev.DeviceID)
	var reply string

	switch {
	case strings.HasPrefix(topic, "/sys/"):
		parts := strings.SplitN(strings.TrimPrefix(topic, "/sys/"), "/", 3)
		if len(parts) >= 2 {
			pk := sanitizeReplySegment(parts[0])
			dev := sanitizeReplySegment(parts[1])
			if dev == "" {
				dev = devID
			}
			if pk != "" && dev != "" {
				reply = "/sys/" + pk + "/" + dev + "/thing/event/property/post_reply"
			}
		}
	case strings.HasPrefix(topic, "$sys/"):
		parts := strings.SplitN(strings.TrimPrefix(topic, "$sys/"), "/", 3)
		if len(parts) >= 2 {
			pid := sanitizeReplySegment(parts[0])
			dev := sanitizeReplySegment(parts[1])
			if dev == "" {
				dev = devID
			}
			if pid != "" && dev != "" {
				reply = "$sys/" + pid + "/" + dev + "/thing/property/post/reply"
			}
		}
	case strings.HasPrefix(topic, "$oc/devices/"):
		parts := strings.SplitN(strings.TrimPrefix(topic, "$oc/devices/"), "/", 2)
		dev := sanitizeReplySegment(parts[0])
		if dev == "" {
			dev = devID
		}
		reqID := sanitizeReplySegment(ev.MsgID)
		if reqID == "" {
			reqID = "ack"
		}
		if dev != "" {
			reply = "$oc/devices/" + dev + "/sys/properties/report/response/request_id=" + reqID
		}
	case strings.HasPrefix(topic, "$thing/up/property/"):
		parts := strings.Split(strings.Trim(strings.TrimPrefix(topic, "$thing/up/property/"), "/"), "/")
		if len(parts) >= 2 {
			pk := sanitizeReplySegment(parts[0])
			dev := sanitizeReplySegment(parts[1])
			if dev == "" {
				dev = devID
			}
			if pk != "" && dev != "" {
				reply = "$thing/down/property/" + pk + "/" + dev
			}
		}
	}

	if reply == "" && devID != "" {
		reply = "devices/" + devID + "/telemetry/ack"
	}
	if !isAllowedInternalReplyTopic(reply) {
		return ""
	}
	return reply
}

func requiresPerMsgIDReply(replyTopic string) bool {
	return strings.HasPrefix(replyTopic, "/sys/") ||
		strings.HasPrefix(replyTopic, "$sys/") ||
		strings.HasPrefix(replyTopic, "$oc/")
}

func sanitizeReplySegment(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if !utf8.ValidString(s) {
		s = strings.ToValidUTF8(s, "_")
	}
	var b strings.Builder
	b.Grow(min(len(s), maxReplySegmentBytes))
	var tmp [utf8.UTFMax]byte
	for _, r := range s {
		var out []byte
		switch {
		case r == 0 || r <= 0x1f || r == 0x7f:
			continue
		case r == '/', r == '+', r == '#':
			out = []byte{'_'}
		case unicode.IsSpace(r):
			out = []byte{'_'}
		default:
			n := utf8.EncodeRune(tmp[:], r)
			out = tmp[:n]
		}
		if b.Len()+len(out) > maxReplySegmentBytes {
			break
		}
		b.Write(out)
	}
	return strings.Trim(b.String(), "/")
}
