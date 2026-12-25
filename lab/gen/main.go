// Load stand: what does the daily index switch cost an OpenSearch cluster.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	nLarge     = 65
	nCommon    = 24
	poolPerTyp = 200
	nShared    = 5
	nOwnInE    = 50
)

var (
	nApps    = envInt("APPS", 250)
	nodes    = []string{"http://127.0.0.1:9201", "http://127.0.0.1:9202", "http://127.0.0.1:9203"}
	nodeSeq  atomic.Int64
	hc       = &http.Client{Timeout: 5 * time.Minute, Transport: &http.Transport{MaxIdleConnsPerHost: 512}}
	rate     = envInt("RATE", 2500)
	batch    = envInt("BATCH", 500)
	outDir   = envStr("OUT", "out")
	appSpec  [][]int
	cdf      []float64
	levels   = []string{"info", "debug", "warn", "error"}
	words    = strings.Fields("request handled upstream timeout retry cache miss hit user session token queue worker job done failed connect read write payload response status route limit")
	midnight = time.Now().UTC().Truncate(24 * time.Hour).Add(24 * time.Hour).UnixMilli()
)

func envInt(k string, d int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil {
		return v
	}
	return d
}

func envStr(k, d string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return d
}

func logf(f string, a ...any) {
	fmt.Printf("%s "+f+"\n", append([]any{time.Now().UTC().Format("15:04:05")}, a...)...)
}

func call(method, path string, body []byte) ([]byte, int, error) {
	u := nodes[int(nodeSeq.Add(1))%len(nodes)] + path
	req, err := http.NewRequest(method, u, bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	ct := "application/json"
	if strings.Contains(path, "_bulk") {
		ct = "application/x-ndjson"
	}
	req.Header.Set("Content-Type", ct)
	resp, err := hc.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	return b, resp.StatusCode, err
}

func must(method, path, body string) []byte {
	b, code, err := call(method, path, []byte(body))
	if err != nil || code >= 300 {
		panic(fmt.Sprintf("%s %s: %d %v %s", method, path, code, err, b))
	}
	return b
}

func fieldName(id int) string {
	typ := []string{"s", "n", "b"}[id/poolPerTyp]
	return fmt.Sprintf("%s_%03d", typ, id%poolPerTyp)
}

func initApps() {
	r := rand.New(rand.NewSource(1))
	sum := 0.0
	appSpec, cdf = make([][]int, nApps), make([]float64, nApps)
	for i := 0; i < nApps; i++ {
		n := 36 + r.Intn(91)
		appSpec[i] = r.Perm(3 * poolPerTyp)[:n]
		sum += 1 / float64(i+1)
		cdf[i] = sum
	}
	for i := range cdf {
		cdf[i] /= sum
	}
}

func mix(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// appOf picks the application of a document with a Zipf distribution: most applications are small.
func appOf(seq int64) int {
	u := float64(mix(uint64(seq))>>11) / (1 << 53)
	return sort.SearchFloat64s(cdf[:], u)
}

func writeDoc(b *bytes.Buffer, seq int64, app int) {
	h := mix(uint64(seq) * 31)
	next := func(n int) int { h = mix(h); return int(h % uint64(n)) }
	fmt.Fprintf(b, `{"@timestamp":"%s","level":"%s","service":"app-%03d","message":"`,
		time.Now().UTC().Format("2006-01-02T15:04:05.000Z"), levels[next(len(levels))], app)
	for i, n := 0, 8+next(10); i < n; i++ {
		b.WriteString(words[next(len(words))])
		b.WriteByte(' ')
	}
	b.WriteByte('"')
	for i := 0; i < nCommon; i++ {
		switch i % 3 {
		case 0:
			fmt.Fprintf(b, `,"c_s%02d":"v%d"`, i, next(1000))
		case 1:
			fmt.Fprintf(b, `,"c_n%02d":%d`, i, next(100000))
		default:
			fmt.Fprintf(b, `,"c_h%02d":"host-%d.zone-%d"`, i, next(40), next(3))
		}
	}
	spec := appSpec[app]
	k := min(12+next(41), len(spec))
	start := next(len(spec))
	// Rare fields: the second half of the set shows up in one document of four.
	if next(4) != 0 && len(spec) > 2*k+2 {
		start = next(len(spec)/2 - k + 1)
	}
	for i := 0; i < k; i++ {
		id := spec[(start+i)%len(spec)]
		switch id / poolPerTyp {
		case 0:
			fmt.Fprintf(b, `,"%s":"val-%d"`, fieldName(id), next(500))
		case 1:
			fmt.Fprintf(b, `,"%s":%d`, fieldName(id), next(1000000))
		default:
			fmt.Fprintf(b, `,"%s":%t`, fieldName(id), next(2) == 0)
		}
	}
	b.WriteString("}\n")
}

func mappingFor(apps []int) string {
	p := map[string]any{}
	typ := func(t string) map[string]any { return map[string]any{"type": t} }
	p["@timestamp"], p["level"], p["service"], p["message"] = typ("date"), typ("keyword"), typ("keyword"), typ("keyword")
	for i := 0; i < nCommon; i++ {
		switch i % 3 {
		case 0:
			p[fmt.Sprintf("c_s%02d", i)] = typ("keyword")
		case 1:
			p[fmt.Sprintf("c_n%02d", i)] = typ("long")
		default:
			p[fmt.Sprintf("c_h%02d", i)] = typ("keyword")
		}
	}
	for _, a := range apps {
		for _, id := range appSpec[a] {
			p[fieldName(id)] = typ([]string{"keyword", "long", "boolean"}[id/poolPerTyp])
		}
	}
	b, _ := json.Marshal(map[string]any{"properties": p})
	return string(b)
}

const template = `{"index_patterns":["app-*","shared-*"],"template":{
"settings":{"number_of_shards":1,"number_of_replicas":1,"refresh_interval":"30s","index.translog.durability":"async","index.mapping.total_fields.limit":2000},
"mappings":{"dynamic_templates":[{"strings":{"match_mapping_type":"string","mapping":{"type":"keyword","ignore_above":1024}}}],
"properties":{"@timestamp":{"type":"date"},"message":{"type":"keyword"}}}}}`

type index struct {
	name     string
	mapping  string
	creation int64
}

func createIndex(ix index) error {
	var parts []string
	if ix.creation > 0 {
		parts = append(parts, fmt.Sprintf(`"settings":{"index.creation_date":%d}`, ix.creation))
	}
	if ix.mapping != "" {
		parts = append(parts, `"mappings":`+ix.mapping)
	}
	b, code, err := call("PUT", "/"+ix.name+"?timeout=2m&cluster_manager_timeout=2m", []byte("{"+strings.Join(parts, ",")+"}"))
	if err != nil {
		return err
	}
	if code >= 300 && !bytes.Contains(b, []byte("resource_already_exists")) {
		return fmt.Errorf("%d %s", code, b)
	}
	return nil
}

// createAll creates indices with the given parallelism; pace > 0 starts one index per pace.
func createAll(list []index, parallel int, pace time.Duration) (errs int) {
	var wg sync.WaitGroup
	var failed atomic.Int64
	sem := make(chan struct{}, parallel)
	next := time.Now()
	for _, ix := range list {
		if pace > 0 {
			time.Sleep(time.Until(next))
			next = next.Add(pace)
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(ix index) {
			defer wg.Done()
			defer func() { <-sem }()
			if err := createIndex(ix); err != nil {
				if failed.Add(1) < 4 {
					logf("create %s: %v", ix.name, err)
				}
			}
		}(ix)
	}
	wg.Wait()
	return int(failed.Load())
}

func settle() {
	for i := 0; i < 60; i++ {
		b, _, err := call("GET", "/_cluster/health?wait_for_status=green&wait_for_no_relocating_shards=true&wait_for_events=languid&timeout=30s&cluster_manager_timeout=2m", nil)
		if err == nil && bytes.Contains(b, []byte(`"timed_out":false`)) {
			return
		}
		logf("waiting for green: %s", b)
		time.Sleep(2 * time.Second)
	}
	panic("cluster does not settle")
}

type variant struct {
	name      string
	precreate string // "", "empty", "mapping"
	spread    float64
	shared    bool
	perIndex  bool
	inflight  int
	settings  map[string]any
	paced     bool
	dumps     bool
	noSwitch  bool
	// smallSpread moves the switch of the small applications (rank >= nLarge) to a fixed
	// moment of this window, by a hash of the name; never means they keep their index.
	smallSpread float64
	observe     float64       // fixed observation window after the switch
	deploy      int           // create this many indices of the small applications, no switch
	pace        time.Duration // between two deploy creations
}

const never = 1e12

var variants = map[string]variant{
	"A":      {name: "A", dumps: true},
	"B":      {name: "B", precreate: "empty", dumps: true},
	"C":      {name: "C", precreate: "mapping"},
	"D":      {name: "D", spread: 600},
	"E":      {name: "E", shared: true},
	"F":      {name: "F", perIndex: true},
	"F256":   {name: "F256", perIndex: true, inflight: 256},
	"G":      {name: "G", dumps: true, settings: map[string]any{"indices.mapping.max_in_flight_updates": 30}},
	"BG":     {name: "BG", precreate: "empty", dumps: true, settings: map[string]any{"indices.mapping.max_in_flight_updates": 30}},
	"warm":   {name: "warm", noSwitch: true},
	"H":      {name: "H", smallSpread: never},
	"H2":     {name: "H2", smallSpread: (360 - nLarge) * 40, observe: 360},
	"H2f":    {name: "H2f", smallSpread: (360 - nLarge) * 8, observe: 360},
	"depAll": {name: "depAll", noSwitch: true, deploy: 360 - nLarge},
	"dep2":   {name: "dep2", noSwitch: true, deploy: 150, pace: 2 * time.Second},
	"dep5":   {name: "dep5", noSwitch: true, deploy: 60, pace: 5 * time.Second},
	"Bpaced": {name: "Bpaced", precreate: "empty", paced: true},
	"Cpaced": {name: "Cpaced", precreate: "mapping", paced: true},
}

func indexName(v variant, app int, day string) string {
	if v.shared && app >= nOwnInE {
		return fmt.Sprintf("shared-%d-%s", app%nShared, day)
	}
	return fmt.Sprintf("app-%03d-%s", app, day)
}

func indexSet(v variant, day string, withMapping bool) []index {
	members := map[string][]int{}
	var order []string
	for a := 0; a < nApps; a++ {
		n := indexName(v, a, day)
		if members[n] == nil {
			order = append(order, n)
		}
		members[n] = append(members[n], a)
	}
	var out []index
	for _, n := range order {
		ix := index{name: n}
		if withMapping {
			ix.mapping = mappingFor(members[n])
		}
		out = append(out, ix)
	}
	return out
}

type lat struct{ at, ms float64 }

type pend struct {
	at      float64
	n       int
	maxWait float64
}

type engine struct {
	v        variant
	old, new string
	start    time.Time
	switchAt atomic.Uint64 // float64 bits, seconds from start

	mu       sync.Mutex
	cursor   int64
	retry    []int64
	buffers  map[string]*buffer
	ready    [][]int64
	acked    []int64 // per second
	backlog  []int64 // per second
	ackTotal int64
	lats     []lat
	pends    []pend
	rejected map[string]int // documents refused inside a 200 bulk response
	failed   map[string]int // documents of bulk requests that failed as a whole
	stop     atomic.Bool
	wg       sync.WaitGroup
}

type buffer struct {
	seqs  []int64
	since time.Time
}

func (e *engine) now() float64 { return time.Since(e.start).Seconds() }

// name routes a document by the time it was produced, not by the time it is sent.
func (e *engine) name(seq int64) (string, int) {
	app := appOf(seq)
	at := float64(seq) / float64(rate)
	sw := math.Float64frombits(e.switchAt.Load())
	if e.v.spread > 0 {
		sw += float64(mix(uint64(app)+7)%1000) / 1000 * e.v.spread
	}
	if e.v.smallSpread > 0 && app >= nLarge {
		sw += float64(mix(uint64(app)+7)%1000000) / 1e6 * e.v.smallSpread
	}
	day := e.old
	if at >= sw {
		day = e.new
	}
	return indexName(e.v, app, day), app
}

func (e *engine) produced() int64 { return int64(e.now() * float64(rate)) }

func (e *engine) take() []int64 {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.ready) > 0 {
		s := e.ready[0]
		e.ready = e.ready[1:]
		return s
	}
	if e.v.perIndex {
		return nil
	}
	avail := e.produced() - e.cursor
	if len(e.retry) == 0 && avail < int64(batch) && (avail == 0 || e.now()-float64(e.cursor)/float64(rate) < 1) {
		return nil
	}
	n := min(len(e.retry), batch)
	s := append([]int64(nil), e.retry[:n]...)
	e.retry = e.retry[n:]
	for ; len(s) < batch && avail > 0; avail-- {
		s = append(s, e.cursor)
		e.cursor++
	}
	return s
}

// partition fills one buffer per index, as a partitioned sink does.
func (e *engine) partition() {
	defer e.wg.Done()
	for !e.stop.Load() {
		e.mu.Lock()
		add := func(seq int64) {
			n, _ := e.name(seq)
			b := e.buffers[n]
			if b == nil {
				b = &buffer{}
				e.buffers[n] = b
			}
			if len(b.seqs) == 0 {
				b.since = time.Now()
			}
			b.seqs = append(b.seqs, seq)
			if len(b.seqs) >= batch {
				e.ready = append(e.ready, b.seqs)
				b.seqs = nil
			}
		}
		for p := e.produced(); e.cursor < p; e.cursor++ {
			add(e.cursor)
		}
		for _, s := range e.retry {
			add(s)
		}
		e.retry = nil
		for _, b := range e.buffers {
			if len(b.seqs) > 0 && time.Since(b.since) > 2*time.Second {
				e.ready = append(e.ready, b.seqs)
				b.seqs = nil
			}
		}
		e.mu.Unlock()
		time.Sleep(20 * time.Millisecond)
	}
}

type bulkResp struct {
	Errors bool `json:"errors"`
	Items  []map[string]struct {
		Status int `json:"status"`
		Error  struct {
			Type string `json:"type"`
		} `json:"error"`
	} `json:"items"`
}

func (e *engine) worker() {
	defer e.wg.Done()
	var body bytes.Buffer
	for !e.stop.Load() {
		seqs := e.take()
		if seqs == nil {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		body.Reset()
		for _, s := range seqs {
			n, app := e.name(s)
			fmt.Fprintf(&body, `{"index":{"_index":"%s"}}`+"\n", n)
			writeDoc(&body, s, app)
		}
		at := e.now()
		// No timeout parameter: the default of one minute applies, also to index auto-creation.
		b, code, err := call("POST", "/_bulk?filter_path=errors,items.*.status,items.*.error.type", body.Bytes())
		var r bulkResp
		var retry []int64
		rejected := map[string]int{}
		whole := ""
		if err != nil || code >= 300 || json.Unmarshal(b, &r) != nil {
			retry = seqs
			whole = fmt.Sprintf("request_%d", code)
		} else if r.Errors {
			for i, it := range r.Items {
				for _, x := range it {
					if x.Status >= 300 {
						retry = append(retry, seqs[i])
						rejected[x.Error.Type]++
					}
				}
			}
		}
		end := e.now()
		ok := int64(len(seqs) - len(retry))
		e.mu.Lock()
		e.lats = append(e.lats, lat{at, (end - at) * 1000})
		e.ackTotal += ok
		sec := int(end)
		for len(e.acked) <= sec {
			e.acked = append(e.acked, 0)
		}
		e.acked[sec] += ok
		e.retry = append(e.retry, retry...)
		for k, v := range rejected {
			e.rejected[k] += v
		}
		if whole != "" {
			e.failed[whole] += len(seqs)
		}
		e.mu.Unlock()
		if len(retry) > 0 {
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func (e *engine) sample() {
	defer e.wg.Done()
	for !e.stop.Load() {
		at := e.now()
		b, code, err := call("GET", "/_cluster/pending_tasks?cluster_manager_timeout=2m", nil)
		var r struct {
			Tasks []struct {
				Wait float64 `json:"time_in_queue_millis"`
			} `json:"tasks"`
		}
		if err == nil && code == 200 && json.Unmarshal(b, &r) == nil {
			p := pend{at: at, n: len(r.Tasks)}
			for _, t := range r.Tasks {
				p.maxWait = max(p.maxWait, t.Wait)
			}
			e.mu.Lock()
			e.pends = append(e.pends, p)
			e.mu.Unlock()
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (e *engine) watchBacklog() {
	defer e.wg.Done()
	for !e.stop.Load() {
		e.mu.Lock()
		for sec := int(e.now()); len(e.backlog) <= sec; {
			e.backlog = append(e.backlog, e.produced()-e.ackTotal)
		}
		e.mu.Unlock()
		time.Sleep(200 * time.Millisecond)
	}
}

func startEngine(v variant, old, new string) *engine {
	e := &engine{v: v, old: old, new: new, start: time.Now(), buffers: map[string]*buffer{}, rejected: map[string]int{}, failed: map[string]int{}}
	e.switchAt.Store(math.Float64bits(math.Inf(1)))
	n := v.inflight
	if n == 0 {
		n = envInt("INFLIGHT", 32)
	}
	e.wg.Add(n + 2)
	for i := 0; i < n; i++ {
		go e.worker()
	}
	go e.sample()
	go e.watchBacklog()
	if v.perIndex {
		e.wg.Add(1)
		go e.partition()
	}
	return e
}

type window struct {
	MeanRate   float64 `json:"mean_rate"`
	Min5s      float64 `json:"min_5s_rate"`
	Below50    int     `json:"s_below_50"`
	MaxBacklog int64   `json:"max_backlog"`
	P95        float64 `json:"bulk_p95_ms"`
	MaxLat     float64 `json:"bulk_max_ms"`
	MaxPending int     `json:"max_pending"`
	MaxWait    float64 `json:"max_wait_ms"`
}

func (e *engine) window(from, to float64) window {
	e.mu.Lock()
	defer e.mu.Unlock()
	w := window{Min5s: math.Inf(1)}
	a, b := int(math.Ceil(from)), int(to)
	get := func(s []int64, i int) int64 {
		if i >= 0 && i < len(s) {
			return s[i]
		}
		return 0
	}
	sum := int64(0)
	for s := a; s < b; s++ {
		n := get(e.acked, s)
		sum += n
		if float64(n) < 0.5*float64(rate) {
			w.Below50++
		}
		if s+5 <= b {
			m := int64(0)
			for i := s; i < s+5; i++ {
				m += get(e.acked, i)
			}
			w.Min5s = min(w.Min5s, float64(m)/5)
		}
		w.MaxBacklog = max(w.MaxBacklog, get(e.backlog, s))
	}
	if b > a {
		w.MeanRate = float64(sum) / float64(b-a)
	}
	if math.IsInf(w.Min5s, 1) {
		w.Min5s = w.MeanRate
	}
	var ms []float64
	for _, l := range e.lats {
		if l.at+l.ms/1000 >= from && l.at < to {
			ms = append(ms, l.ms)
		}
	}
	sort.Float64s(ms)
	if len(ms) > 0 {
		w.P95 = ms[len(ms)*95/100]
		w.MaxLat = ms[len(ms)-1]
	}
	for _, p := range e.pends {
		if p.at >= from && p.at < to {
			w.MaxPending = max(w.MaxPending, p.n)
			w.MaxWait = max(w.MaxWait, p.maxWait)
		}
	}
	return w
}

func sleepUntil(e *engine, t float64) {
	for e.now() < t {
		time.Sleep(200 * time.Millisecond)
	}
}

type dump struct {
	At      float64 `json:"at_s"`
	Node    string  `json:"node"`
	Write   int     `json:"write_threads"`
	Blocked int     `json:"blocked_in_mapping_update"`
}

// threadDumps counts write threads that wait inside MappingUpdatedAction.
func threadDumps(e *engine, sw float64, save string, done <-chan struct{}) []dump {
	var out []dump
	var sampleStack string
	defer func() { os.WriteFile(save, []byte(sampleStack), 0o644) }()
	for _, off := range []float64{2, 6, 12, 25, 45, 70, 100, 140, 200, 280, 380} {
		for e.now() < sw+off {
			select {
			case <-done:
				return out
			case <-time.After(200 * time.Millisecond):
			}
		}
		for _, node := range []string{"os1", "os2", "os3"} {
			at := e.now() - sw
			b, err := exec.Command("docker", "exec", node, "bash", "-c",
				`j=/usr/share/opensearch/jdk/bin; $j/jcmd $($j/jcmd -l | grep -i opensearch | cut -d' ' -f1 | head -1) Thread.print`).CombinedOutput()
			if err != nil {
				logf("thread dump: %v %.200s", err, b)
				continue
			}
			d := dump{At: math.Round(at), Node: node}
			for _, th := range strings.Split(string(b), "\n\n") {
				if !strings.Contains(strings.SplitN(th, "\n", 2)[0], "][write][") {
					continue
				}
				d.Write++
				if strings.Contains(th, "MappingUpdatedAction.updateMappingOnClusterManager") {
					d.Blocked++
					if sampleStack == "" {
						sampleStack = th
					}
				}
			}
			out = append(out, d)
		}
	}
	return out
}

type tasks struct {
	CreateIndex   int     `json:"create_index"`
	PutMapping    int     `json:"put_mapping_tasks"`
	PutUpdates    int     `json:"put_mapping_state_updates"`
	CreateCompute float64 `json:"create_compute_p50_ms"`
	CreatePublish float64 `json:"create_publish_p50_ms"`
	PutCompute    float64 `json:"put_mapping_compute_p50_ms"`
	PutPublish    float64 `json:"put_mapping_publish_p50_ms"`
}

var (
	batchRe = regexp.MustCompile(`count:(\d+) and sample tasks: (auto create|create-index|put-mapping)`)
	tookRe  = regexp.MustCompile(`took \[([0-9.]+)(ms|s|m|micros|nanos)\] to compute cluster state update`)
	verRe   = regexp.MustCompile(`publishing cluster state version \[(\d+)\]`)
	doneRe  = regexp.MustCompile(`on successful publication of cluster state \(version: (\d+),`)
)

func millis(v, unit string) float64 {
	f, _ := strconv.ParseFloat(v, 64)
	return f * map[string]float64{"nanos": 1e-6, "micros": 1e-3, "ms": 1, "s": 1000, "m": 60000}[unit]
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	sort.Float64s(v)
	return v[len(v)/2]
}

func logTime(l string) time.Time {
	if len(l) < 25 {
		return time.Time{}
	}
	t, _ := time.Parse("2006-01-02T15:04:05,000", l[1:24])
	return t
}

// countTasks reads the DEBUG log of the elected cluster manager.
func countTasks(since, until time.Time, save string) tasks {
	cm := strings.TrimSpace(string(must("GET", "/_cat/cluster_manager?h=node", "")))
	out, err := exec.Command("docker", "logs", "--since", since.UTC().Format(time.RFC3339Nano),
		"--until", until.UTC().Format(time.RFC3339Nano), cm).CombinedOutput()
	if err != nil {
		logf("docker logs: %v", err)
	}
	var t tasks
	comp, pub := map[string][]float64{}, map[string][]float64{}
	published := map[string]time.Time{}
	var sampleLines []string
	seen := map[string]int{}
	for _, l := range strings.Split(string(out), "\n") {
		kind, n := "", 0
		if m := batchRe.FindStringSubmatch(l); m != nil {
			n, _ = strconv.Atoi(m[1])
			kind = "create"
			if m[2] == "put-mapping" {
				kind = "put"
			}
		}
		if kind != "" && strings.Contains(l, "executing cluster state update for") {
			if kind == "put" {
				t.PutMapping += n
				t.PutUpdates++
			} else {
				t.CreateIndex += n
			}
			if seen[kind] < 3 {
				seen[kind]++
				sampleLines = append(sampleLines, l[:min(len(l), 900)])
			}
		}
		if m := tookRe.FindStringSubmatch(l); m != nil && kind != "" {
			comp[kind] = append(comp[kind], millis(m[1], m[2]))
		}
		if m := verRe.FindStringSubmatch(l); m != nil {
			published[m[1]] = logTime(l)
		}
		if m := doneRe.FindStringSubmatch(l); m != nil && kind != "" {
			if at, ok := published[m[1]]; ok {
				pub[kind] = append(pub[kind], float64(logTime(l).Sub(at).Milliseconds()))
			}
		}
	}
	t.CreateCompute, t.CreatePublish = median(comp["create"]), median(pub["create"])
	t.PutCompute, t.PutPublish = median(comp["put"]), median(pub["put"])
	os.WriteFile(save, []byte(strings.Join(sampleLines, "\n")), 0o644)
	return t
}

type result struct {
	Variant   string         `json:"variant"`
	Cycle     int            `json:"cycle"`
	Prefill   int            `json:"prefill"`
	Rate      int            `json:"offered_rate"`
	NewIdx    int            `json:"new_indices"`
	Before    window         `json:"before"`
	First     window         `json:"first_120s"`
	During    window         `json:"switch"`
	Recovered bool           `json:"recovered"`
	Tail      *window        `json:"after_120s,omitempty"`
	Observed  float64        `json:"observed_s"`
	After     window         `json:"after"`
	Recovery  float64        `json:"recovery_s"`
	Tasks     tasks          `json:"tasks"`
	PreSec    float64        `json:"precreate_s,omitempty"`
	Pre       *window        `json:"precreate,omitempty"`
	PreTasks  *tasks         `json:"precreate_tasks,omitempty"`
	PreErrors int            `json:"precreate_errors,omitempty"`
	Rejected  map[string]int `json:"rejected_docs_in_200"`
	Failed    map[string]int `json:"docs_in_failed_requests"`
	Dumps     []dump         `json:"thread_dumps,omitempty"`
}

func setSettings(m map[string]any, reset bool) {
	if len(m) == 0 {
		return
	}
	s := map[string]any{}
	for k, v := range m {
		if reset {
			v = nil
		}
		s[k] = v
	}
	b, _ := json.Marshal(map[string]any{"transient": s})
	must("PUT", "/_cluster/settings", string(b))
}

func cycle(v variant, c, prefill int) {
	old, nw := fmt.Sprintf("c%da", c), fmt.Sprintf("c%db", c)
	logf("== cycle %d variant %s", c, v.name)
	createAll(indexSet(v, old, true), 4, 0)
	settle()
	setSettings(v.settings, false)
	time.Sleep(5 * time.Second)
	e := startEngine(v, old, nw)
	res := result{Variant: v.name, Cycle: c, Prefill: prefill, Rate: rate, NewIdx: len(indexSet(v, nw, false))}
	sleepUntil(e, 40)
	res.Before = e.window(15, 40)

	if v.precreate != "" {
		list := indexSet(v, nw, v.precreate == "mapping")
		for i := range list {
			list[i].creation = midnight
		}
		parallel, pace := 8, time.Duration(0)
		if v.paced {
			list = list[:envInt("PACED_N", 90)]
			parallel, pace = 64, time.Second
			res.NewIdx = len(list)
		}
		t0, w0 := e.now(), time.Now()
		res.PreErrors = createAll(list, parallel, pace)
		t1, w1 := e.now(), time.Now()
		res.PreSec = t1 - t0
		sleepUntil(e, t1+15)
		pw := e.window(t0, t1+10)
		res.Pre = &pw
		pt := countTasks(w0, w1.Add(2*time.Second), fmt.Sprintf("%s/log-%d-%s-pre.txt", outDir, c, v.name))
		res.PreTasks = &pt
		logf("precreate %.1fs %+v", res.PreSec, pw)
	}

	if v.deploy > 0 {
		var list []index
		for a := nLarge; a < nLarge+v.deploy && a < nApps; a++ {
			list = append(list, index{name: fmt.Sprintf("app-%03d-%s", a, nw), mapping: mappingFor([]int{a})})
		}
		parallel := 32
		if v.pace > 0 {
			parallel = 64
		}
		res.NewIdx = len(list)
		t0, w0 := e.now(), time.Now()
		res.PreErrors = createAll(list, parallel, v.pace)
		t1, w1 := e.now(), time.Now()
		res.PreSec = t1 - t0
		sleepUntil(e, t1+15)
		pw := e.window(t0, t1+10)
		res.Pre = &pw
		pt := countTasks(w0, w1.Add(2*time.Second), fmt.Sprintf("%s/log-%d-%s-pre.txt", outDir, c, v.name))
		res.PreTasks = &pt
		logf("deploy %.1fs %+v", res.PreSec, pw)
	}

	if !v.paced && !v.noSwitch {
		sw := e.now() + 1
		wall := time.Now()
		e.switchAt.Store(math.Float64bits(sw))
		var dumps chan []dump
		done := make(chan struct{})
		if v.dumps {
			dumps = make(chan []dump, 1)
			go func() { dumps <- threadDumps(e, sw, fmt.Sprintf("%s/stack-%d-%s.txt", outDir, c, v.name), done) }()
		}
		minEnd, maxEnd := sw+v.spread+float64(envInt("OBSERVE", 60)), sw+v.spread+720
		if v.observe > 0 {
			minEnd, maxEnd = sw+v.observe, sw+v.observe+120
		}
		sleepUntil(e, minEnd)
		for e.now() < maxEnd && e.window(e.now()-4, e.now()).MaxBacklog > int64(3*rate) {
			time.Sleep(2 * time.Second)
		}
		end := e.now()
		close(done)
		res.First = e.window(sw, min(sw+120, end))
		res.During = e.window(sw, end)
		if end-sw > 150 {
			tail := e.window(sw+120, end)
			res.Tail = &tail
		}
		res.Observed = end - sw
		res.Recovered = e.window(end-4, end).MaxBacklog <= int64(3*rate)
		if v.smallSpread > 0 {
			res.NewIdx = nLarge
			for a := nLarge; a < nApps; a++ {
				if float64(mix(uint64(a)+7)%1000000)/1e6*v.smallSpread < res.Observed {
					res.NewIdx++
				}
			}
		}
		res.After = e.window(end-20, end)
		// Recovery: the last second in which the writer lagged by more than 2 s of load.
		e.mu.Lock()
		for s := int(sw); s < len(e.backlog); s++ {
			if e.backlog[s] > int64(2*rate) {
				res.Recovery = float64(s) - sw
			}
		}
		e.mu.Unlock()
		res.Tasks = countTasks(wall, time.Now(), fmt.Sprintf("%s/log-%d-%s.txt", outDir, c, v.name))
		if dumps != nil {
			res.Dumps = <-dumps
		}
	}
	e.stop.Store(true)
	e.wg.Wait()
	res.Rejected, res.Failed = e.rejected, e.failed
	var csv strings.Builder
	csv.WriteString("sec,acked,backlog\n")
	for s := 0; s < len(e.backlog); s++ {
		a := int64(0)
		if s < len(e.acked) {
			a = e.acked[s]
		}
		fmt.Fprintf(&csv, "%d,%d,%d\n", s, a, e.backlog[s])
	}
	os.WriteFile(fmt.Sprintf("%s/series-%d-%s.csv", outDir, c, v.name), []byte(csv.String()), 0o644)

	setSettings(v.settings, true)
	must("DELETE", "/*-"+old+",*-"+nw+"?timeout=2m&cluster_manager_timeout=2m", "")
	settle()
	j, _ := json.Marshal(res)
	logf("RESULT %s", j)
	f, _ := os.OpenFile(outDir+"/results.jsonl", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	f.Write(append(j, '\n'))
	f.Close()
}

var checkLog strings.Builder

func note(method, path, body string) {
	b, code, err := call(method, path, []byte(body))
	line := fmt.Sprintf("%s %s %s\n-> %d %v %s\n", method, path, body, code, err, strings.TrimSpace(string(b)))
	checkLog.WriteString(line)
	logf("check %s", line)
}

// checkCreationDate creates an index dated next midnight and attaches an age based ISM policy to it
// and to an ordinary index. The ISM verdict is read at the end of the run.
func checkCreationDate() {
	note("PUT", "/chk-future", fmt.Sprintf(`{"settings":{"index.creation_date":%d,"number_of_replicas":1}}`, midnight))
	note("PUT", "/chk-now", `{"settings":{"number_of_replicas":1}}`)
	note("GET", "/_cat/indices/chk-*?v&h=index,health,creation.date,creation.date.string", "")
	note("POST", "/chk-future/_doc?refresh=true", `{"message":"hello","@timestamp":"2026-01-01T00:00:00Z"}`)
	note("GET", "/chk-future/_search?filter_path=hits.total,hits.hits._source", "")
	note("PUT", "/_cluster/settings", `{"persistent":{"plugins.index_state_management.job_interval":1}}`)
	note("PUT", "/_plugins/_ism/policies/chk", `{"policy":{"description":"age check","default_state":"fresh","states":[
{"name":"fresh","actions":[],"transitions":[{"state_name":"aged","conditions":{"min_index_age":"2m"}}]},
{"name":"aged","actions":[],"transitions":[]}]}}`)
	note("POST", "/_plugins/_ism/add/chk-*", `{"policy_id":"chk"}`)
}

func finishCheck() {
	note("GET", "/_cat/indices/chk-*?v&h=index,health,docs.count,creation.date,creation.date.string", "")
	note("GET", "/_plugins/_ism/explain/chk-*", "")
	os.WriteFile(outDir+"/creation-date-check.txt", []byte(checkLog.String()), 0o644)
}

func prefillCluster(n int, budget time.Duration) int {
	t0 := time.Now()
	done := 0
	for done < n && time.Since(t0) < budget {
		var list []index
		for i := done; i < done+200 && i < n; i++ {
			a := i % nApps
			list = append(list, index{name: fmt.Sprintf("app-%03d-h%d", a, i/nApps), mapping: mappingFor([]int{a})})
		}
		if errs := createAll(list, 8, 0); errs > 0 {
			panic("prefill failed")
		}
		var body bytes.Buffer
		for k, ix := range list {
			for d := 0; d < 10; d++ {
				fmt.Fprintf(&body, `{"index":{"_index":"%s"}}`+"\n", ix.name)
				writeDoc(&body, int64((done+k)*100+d), (done+k)%nApps)
			}
		}
		must("POST", "/_bulk?filter_path=errors", body.String())
		done += len(list)
		heap := must("GET", "/_cat/nodes?h=name,heap.percent,cpu,cluster_manager", "")
		logf("prefill %d in %s heap: %s", done, time.Since(t0).Round(time.Second), strings.ReplaceAll(string(heap), "\n", " | "))
	}
	must("POST", "/_flush", "")
	settle()
	return done
}

func main() {
	start := time.Now()
	initApps()
	os.MkdirAll(outDir, 0o755)
	must("PUT", "/_cluster/settings", `{"persistent":{"cluster.max_shards_per_node":20000,"action.destructive_requires_name":false,
"cluster.routing.allocation.disk.threshold_enabled":false,"logger.org.opensearch.cluster.service":"DEBUG"}}`)
	must("PUT", "/_index_template/logs", template)
	checkCreationDate()
	prefill := prefillCluster(envInt("PREFILL", 2000), time.Duration(envInt("PREFILL_MINUTES", 10))*time.Minute)
	logf("prefilled %d", prefill)
	stand := append(must("GET", "/_cat/nodes?v&h=name,version,heap.max,heap.percent,cpu,cluster_manager", ""), must("GET", "/_cluster/health", "")...)
	stand = append(stand, '\n')
	stand = append(stand, must("GET", "/_cat/thread_pool/write?v&h=node_name,size,queue_size", "")...)
	os.WriteFile(outDir+"/stand.txt", stand, 0o644)

	list := strings.Split(envStr("VARIANTS", "A,C,F"), ",")
	for c, name := range list {
		v, ok := variants[name]
		if !ok {
			panic("unknown variant " + name)
		}
		cycle(v, c, prefill)
		summary(prefill)
		if time.Since(start) > time.Duration(envInt("MAX_MINUTES", 55))*time.Minute {
			logf("time budget reached, skip %v", list[c+1:])
			break
		}
	}
	finishCheck()
	data, _ := os.ReadFile(outDir + "/summary.md")
	fmt.Println(string(data))
}

func total(m map[string]int) (n int) {
	for _, v := range m {
		n += v
	}
	return
}

func summary(prefill int) {
	data, _ := os.ReadFile(outDir + "/results.jsonl")
	var b strings.Builder
	fmt.Fprintf(&b, "prefill %d indices, offered %d docs/s\n\n", prefill, rate)
	b.WriteString("| cycle | variant | new idx | before | first 120s | min 5s | s<50% | max backlog | recovery s | recovered | bulk p95 ms | max pending | max wait ms | create | create compute/publish ms | put-mapping | pre s | pre s<50% | pre min 5s | blocked write thr | rejected docs | failed-request docs | after 120 s |\n")
	b.WriteString("|" + strings.Repeat("---|", 23) + "\n")
	for _, l := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		var r result
		if json.Unmarshal([]byte(l), &r) != nil || r.Variant == "warm" {
			continue
		}
		pre := []string{"", "", ""}
		tk := r.Tasks
		if r.Pre != nil {
			pre = []string{fmt.Sprintf("%.0f", r.PreSec), fmt.Sprint(r.Pre.Below50), fmt.Sprintf("%.0f", r.Pre.Min5s)}
		}
		if tk.CreateIndex == 0 && r.PreTasks != nil {
			tk.CreateCompute, tk.CreatePublish = r.PreTasks.CreateCompute, r.PreTasks.CreatePublish
		}
		blocked := ""
		if len(r.Dumps) > 0 {
			m, n := 0, 0
			for _, d := range r.Dumps {
				m = max(m, d.Blocked)
				if d.Blocked > 0 {
					n++
				}
			}
			blocked = fmt.Sprintf("max %d, %d of %d dumps", m, n, len(r.Dumps))
		}
		tail := ""
		if r.Tail != nil {
			tail = fmt.Sprintf("%d s<50%%, min5 %.0f, p95 %.0f ms", r.Tail.Below50, r.Tail.Min5s, r.Tail.P95)
		}
		if r.Pre != nil {
			pre[2] = fmt.Sprintf("%.0f, p95 %.0f ms", r.Pre.Min5s, r.Pre.P95)
		}
		fmt.Fprintf(&b, "| %d | %s | %d | %.0f | %.0f | %.0f | %d | %d | %.0f | %v | %.0f | %d | %.0f | %d | %.0f/%.0f | %d | %s | %s | %s | %s | %d | %d | %s |\n",
			r.Cycle, r.Variant, r.NewIdx, r.Before.MeanRate, r.First.MeanRate, r.During.Min5s, r.During.Below50,
			r.During.MaxBacklog, r.Recovery, r.Recovered, r.During.P95, r.During.MaxPending, r.During.MaxWait, r.Tasks.CreateIndex,
			tk.CreateCompute, tk.CreatePublish, r.Tasks.PutMapping, pre[0], pre[1], pre[2], blocked, total(r.Rejected), total(r.Failed), tail)
	}
	os.WriteFile(outDir+"/summary.md", []byte(b.String()), 0o644)
}
