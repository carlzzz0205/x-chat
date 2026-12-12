package host

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
)

const (
	scheduleFileVersion   = 1
	maxScheduleRunsPerJob = 100
)

type scheduleDiskFile struct {
	Version      int             `json:"version"`
	MigratedBots []string        `json:"migratedBots,omitempty"`
	Jobs         []*ScheduledJob `json:"jobs"`
}

// scheduleStore persists ScheduledJob definitions in <dir>/schedules.json and
// per-job execution logs in <dir>/schedule_runs/<jobId>.jsonl using atomic writes.
type scheduleStore struct {
	dir string

	mu           sync.Mutex
	jobs         map[string]*ScheduledJob
	migratedBots map[string]bool
	runsMu       sync.Mutex
}

func openScheduleStore(dir string) (*scheduleStore, error) {
	st := &scheduleStore{
		dir:          dir,
		jobs:         map[string]*ScheduledJob{},
		migratedBots: map[string]bool{},
	}
	if dir == "" {
		return st, nil
	}
	if err := os.MkdirAll(filepath.Join(dir, "schedule_runs"), 0o755); err != nil {
		return nil, err
	}
	b, err := os.ReadFile(st.jobsPath())
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return st, nil
		}
		return nil, err
	}
	var disk scheduleDiskFile
	if err := json.Unmarshal(b, &disk); err != nil {
		logf("读取 schedules.json 失败，将使用空列表: %v", err)
		return st, nil
	}
	for _, bid := range disk.MigratedBots {
		if bid = strings.TrimSpace(bid); bid != "" {
			st.migratedBots[bid] = true
		}
	}
	for _, j := range disk.Jobs {
		if j != nil && strings.TrimSpace(j.ID) != "" {
			cp := *j
			st.jobs[cp.ID] = &cp
		}
	}
	return st, nil
}

func (s *scheduleStore) jobsPath() string {
	return filepath.Join(s.dir, "schedules.json")
}

func (s *scheduleStore) runsPath(jobID string) string {
	return filepath.Join(s.dir, "schedule_runs", jobID+".jsonl")
}

func (s *scheduleStore) saveLocked() error {
	if s.dir == "" {
		return nil
	}
	jobs := make([]*ScheduledJob, 0, len(s.jobs))
	for _, j := range s.jobs {
		cp := *j
		jobs = append(jobs, &cp)
	}
	sort.Slice(jobs, func(i, j int) bool {
		if jobs[i].CreatedAt != jobs[j].CreatedAt {
			return jobs[i].CreatedAt < jobs[j].CreatedAt
		}
		return jobs[i].ID < jobs[j].ID
	})
	migrated := make([]string, 0, len(s.migratedBots))
	for bid := range s.migratedBots {
		migrated = append(migrated, bid)
	}
	sort.Strings(migrated)
	disk := scheduleDiskFile{
		Version:      scheduleFileVersion,
		MigratedBots: migrated,
		Jobs:         jobs,
	}
	data, err := json.MarshalIndent(disk, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(s.jobsPath(), data)
}

func (s *scheduleStore) list(botID string) []ScheduledJob {
	s.mu.Lock()
	defer s.mu.Unlock()
	filter := strings.TrimSpace(botID)
	out := make([]ScheduledJob, 0, len(s.jobs))
	for _, j := range s.jobs {
		if filter != "" && j.BotID != filter {
			continue
		}
		out = append(out, *j)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].CreatedAt != out[j].CreatedAt {
			return out[i].CreatedAt < out[j].CreatedAt
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *scheduleStore) get(id string) (ScheduledJob, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return ScheduledJob{}, false
	}
	return *j, true
}

func (s *scheduleStore) put(job ScheduledJob) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cp := job
	s.jobs[cp.ID] = &cp
	return s.saveLocked()
}

func (s *scheduleStore) update(id string, fn func(*ScheduledJob)) (ScheduledJob, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[id]
	if !ok {
		return ScheduledJob{}, false, nil
	}
	fn(j)
	cp := *j
	return cp, true, s.saveLocked()
}

func (s *scheduleStore) remove(id string) (bool, error) {
	s.mu.Lock()
	_, ok := s.jobs[id]
	if !ok {
		s.mu.Unlock()
		return false, nil
	}
	delete(s.jobs, id)
	err := s.saveLocked()
	s.mu.Unlock()
	if s.dir != "" {
		s.runsMu.Lock()
		_ = os.Remove(s.runsPath(id))
		s.runsMu.Unlock()
	}
	return true, err
}

func (s *scheduleStore) isBotMigrated(botID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.migratedBots[botID]
}

func (s *scheduleStore) markBotMigrated(botID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.migratedBots[botID] {
		return nil
	}
	s.migratedBots[botID] = true
	return s.saveLocked()
}

func (s *scheduleStore) readRunsLocked(jobID string) []ScheduleRun {
	if s.dir == "" {
		return []ScheduleRun{}
	}
	f, err := os.Open(s.runsPath(jobID))
	if err != nil {
		return []ScheduleRun{}
	}
	defer f.Close()
	out := []ScheduleRun{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 16*1024), 1024*1024)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var r ScheduleRun
		if json.Unmarshal([]byte(line), &r) == nil && r.ID != "" {
			out = append(out, r)
		}
	}
	return out
}

func (s *scheduleStore) writeRunsLocked(jobID string, runs []ScheduleRun) error {
	if s.dir == "" {
		return nil
	}
	if len(runs) > maxScheduleRunsPerJob {
		runs = runs[len(runs)-maxScheduleRunsPerJob:]
	}
	var b strings.Builder
	for _, r := range runs {
		raw, err := json.Marshal(r)
		if err != nil {
			continue
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	return writeAtomic(s.runsPath(jobID), []byte(b.String()))
}

// upsertRun appends a new run or updates an existing run with the same ID,
// keeping the last maxScheduleRunsPerJob entries on disk.
func (s *scheduleStore) upsertRun(run ScheduleRun) error {
	if strings.TrimSpace(run.JobID) == "" || strings.TrimSpace(run.ID) == "" {
		return nil
	}
	s.runsMu.Lock()
	defer s.runsMu.Unlock()
	runs := s.readRunsLocked(run.JobID)
	replaced := false
	for i := range runs {
		if runs[i].ID == run.ID {
			runs[i] = run
			replaced = true
			break
		}
	}
	if !replaced {
		runs = append(runs, run)
	}
	return s.writeRunsLocked(run.JobID, runs)
}

// listRuns returns the most recent runs for jobID in reverse chronological order.
func (s *scheduleStore) listRuns(jobID string, limit int) []ScheduleRun {
	if strings.TrimSpace(jobID) == "" {
		return []ScheduleRun{}
	}
	if limit <= 0 || limit > maxScheduleRunsPerJob {
		limit = 50
	}
	s.runsMu.Lock()
	runs := s.readRunsLocked(jobID)
	s.runsMu.Unlock()
	if len(runs) == 0 {
		return []ScheduleRun{}
	}
	sort.Slice(runs, func(i, j int) bool {
		if runs[i].StartedAt != runs[j].StartedAt {
			return runs[i].StartedAt > runs[j].StartedAt
		}
		return runs[i].ID > runs[j].ID
	})
	if len(runs) > limit {
		runs = runs[:limit]
	}
	return runs
}
