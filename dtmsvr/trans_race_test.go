/*
 * Copyright (c) 2021 yedf. All rights reserved.
 * Use of this source code is governed by a BSD-style
 * license that can be found in the LICENSE file.
 */

package dtmsvr

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dtm-labs/dtm/client/dtmcli"
	"github.com/dtm-labs/dtm/client/dtmcli/dtmimp"
	"github.com/dtm-labs/dtm/dtmsvr/config"
	"github.com/dtm-labs/dtm/dtmsvr/storage"
	"github.com/dtm-labs/dtm/dtmutil"
	"github.com/stretchr/testify/assert"
)

// TestMain pins a fresh boltdb store inside a temp directory. The registry
// caches the first created store and boltdb.NewStore always opens ./dtm.bolt
// under the current working directory, so both must be set before the first
// GetStore call.
func TestMain(m *testing.M) {
	config.MustLoadConfig("")
	dir, err := os.MkdirTemp("", "dtm_race_*")
	if err != nil {
		panic(err)
	}
	if err := os.Chdir(dir); err != nil {
		panic(err)
	}
	conf.Store.Driver = config.BoltDb
	conf.TimeoutToFail = 35
	conf.RetryInterval = 10
	os.Exit(m.Run())
}

// branchHits counts requests per branch op behind one httptest server.
type branchHits struct {
	mu     sync.Mutex
	counts map[string]int
	// failNext maps op to the http status returned by the next request of that
	// op; the entry is consumed once.
	failNext map[string]int
}

func newBranchHits() *branchHits {
	return &branchHits{counts: map[string]int{}, failNext: map[string]int{}}
}

func (h *branchHits) setFailNext(op string, status int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failNext[op] = status
}

func (h *branchHits) count(op string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.counts[op]
}

func (h *branchHits) handler(w http.ResponseWriter, r *http.Request) {
	op := r.URL.Query().Get("op")
	h.mu.Lock()
	h.counts[op]++
	status := h.failNext[op]
	if status != 0 {
		delete(h.failNext, op)
	}
	h.mu.Unlock()
	if status != 0 {
		w.WriteHeader(status)
		_, _ = w.Write([]byte("injected failure"))
		return
	}
	w.WriteHeader(http.StatusOK)
}

// newBranchServer serves all branch ops through one server and returns it
// together with the hit counters.
func newBranchServer() (*httptest.Server, *branchHits) {
	hits := newBranchHits()
	ts := httptest.NewServer(http.HandlerFunc(hits.handler))
	return ts, hits
}

// newPreparedGlobal saves a prepared tcc/xa global with one registered branch
// (cancel/confirm for tcc, rollback/commit for xa) and returns it.
func newPreparedGlobal(t *testing.T, gid, transType string, ts *httptest.Server) *TransGlobal {
	g := &TransGlobal{}
	g.Gid = gid
	g.TransType = transType
	g.Status = dtmcli.StatusPrepared
	g.Protocol = dtmimp.ProtocolHTTP
	g.WaitResult = true
	branches, err := g.saveNew()
	assert.Nil(t, err)
	assert.Equal(t, 0, len(branches)) // tcc/xa GenBranches returns empty

	ops := map[string][2]string{
		"tcc": {dtmimp.OpCancel, dtmimp.OpConfirm},
		"xa":  {dtmimp.OpRollback, dtmimp.OpCommit},
	}[transType]
	bs := []TransBranch{
		{Gid: gid, BranchID: "01", Op: ops[0], URL: ts.URL + "/branch?op=" + ops[0], Status: dtmcli.StatusPrepared},
		{Gid: gid, BranchID: "01", Op: ops[1], URL: ts.URL + "/branch?op=" + ops[1], Status: dtmcli.StatusPrepared},
	}
	GetStore().LockGlobalSaveBranches(gid, dtmcli.StatusPrepared, bs, -1)
	return g
}

// newSubmitRequest builds the request object a client would send for gid.
func newSubmitRequest(gid, transType string) *TransGlobal {
	t := &TransGlobal{}
	t.Gid = gid
	t.TransType = transType
	t.Status = dtmcli.StatusSubmitted
	t.WaitResult = true
	return t
}

func withForward(seconds int, fn func()) {
	old := NowForwardDuration
	NowForwardDuration = time.Duration(seconds) * time.Second
	defer func() { NowForwardDuration = old }()
	fn()
}

// (a) cron wins prepared->aborting first; the late submit gets ErrFailure
// carrying "aborting" instead of a storage: NotFound panic, and the stored
// status stays aborting.
func TestTccSubmitLosesToCronTimeout(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)

	// cron turn: park in aborting by making cancel return ErrOngoing (425).
	hits.setFailNext(dtmimp.OpCancel, http.StatusTooEarly)
	cron := GetTransGlobal(gid)
	withForward(40, func() {
		assert.True(t, errors.Is(cron.Process(GetStore().FindBranches(gid)), dtmcli.ErrOngoing))
	})
	assert.Equal(t, dtmcli.StatusAborting, GetTransGlobal(gid).Status)
	assert.Equal(t, "Timeout after 35 seconds", GetTransGlobal(gid).RollbackReason)

	// late submit with a stale object must be adjudicated, not panicked.
	r := svcSubmit(newSubmitRequest(gid, "tcc"))
	err, ok := r.(error)
	assert.True(t, ok)
	assert.True(t, errors.Is(err, dtmcli.ErrFailure))
	assert.Contains(t, err.Error(), dtmcli.StatusAborting)
	assert.NotContains(t, err.Error(), "storage: NotFound")
	assert.Equal(t, dtmcli.StatusAborting, getStoredStatus(gid))
	assert.Equal(t, 0, hits.count(dtmimp.OpConfirm))
}

// (b) submit wins prepared->submitted first; the stale cron copy's timeout
// turn returns nil, the stored status stays submitted, next_cron_time is
// untouched and the cron index still serves the gid.
func TestTccCronLosesToSubmit(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)

	// submit wins, park in submitted by making confirm return ErrOngoing.
	hits.setFailNext(dtmimp.OpConfirm, http.StatusTooEarly)
	r := svcSubmit(newSubmitRequest(gid, "tcc"))
	assert.True(t, errors.Is(r.(error), dtmcli.ErrOngoing))
	stored := GetTransGlobal(gid)
	assert.Equal(t, dtmcli.StatusSubmitted, stored.Status)
	nextCronBefore := stored.NextCronTime

	// stale cron copy (still prepared) does a timeout turn.
	stale := GetTransGlobal(gid)
	stale.Status = dtmcli.StatusPrepared
	withForward(40, func() {
		err := stale.Process(GetStore().FindBranches(gid))
		assert.Nil(t, err)
	})
	after := GetTransGlobal(gid)
	assert.Equal(t, dtmcli.StatusSubmitted, after.Status)
	assert.Equal(t, *nextCronBefore, *after.NextCronTime)

	// the cron index key must still resolve to this gid.
	locked := GetStore().LockOneGlobalTrans(time.Hour)
	assert.NotNil(t, locked)
	assert.Equal(t, gid, locked.Gid)
}

// xa shares the same ProcessOnce structure: a stale cron turn gives up quietly.
func TestXaCronLosesToSubmit(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "xa", ts)

	hits.setFailNext(dtmimp.OpCommit, http.StatusTooEarly)
	assert.True(t, errors.Is(svcSubmit(newSubmitRequest(gid, "xa")).(error), dtmcli.ErrOngoing))
	assert.Equal(t, dtmcli.StatusSubmitted, getStoredStatus(gid))

	stale := GetTransGlobal(gid)
	stale.Status = dtmcli.StatusPrepared
	withForward(40, func() {
		assert.Nil(t, stale.Process(GetStore().FindBranches(gid)))
	})
	assert.Equal(t, dtmcli.StatusSubmitted, getStoredStatus(gid))
}

// savePreparedLikeSQL stores a record shaped like an sql readback: the
// top-level TimeoutToFail is zero while the Options column carries 5.
func savePreparedLikeSQL(t *testing.T, gid, transType string, ts *httptest.Server) {
	now := time.Now()
	next := dtmutil.GetNextTime(10)
	g := &storage.TransGlobalStore{
		Gid:              gid,
		TransType:        transType,
		Status:           dtmcli.StatusPrepared,
		Protocol:         dtmimp.ProtocolHTTP,
		Options:          `{"wait_result":true,"timeout_to_fail":5}`,
		NextCronTime:     next,
		NextCronInterval: 10,
	}
	g.CreateTime = &now
	g.UpdateTime = &now
	err := GetStore().MaySaveNewTrans(g, []TransBranch{})
	assert.Nil(t, err)
	ops := map[string][2]string{
		"tcc": {dtmimp.OpCancel, dtmimp.OpConfirm},
		"xa":  {dtmimp.OpRollback, dtmimp.OpCommit},
	}[transType]
	bs := []TransBranch{
		{Gid: gid, BranchID: "01", Op: ops[0], URL: ts.URL + "/branch?op=" + ops[0], Status: dtmcli.StatusPrepared},
		{Gid: gid, BranchID: "01", Op: ops[1], URL: ts.URL + "/branch?op=" + ops[1], Status: dtmcli.StatusPrepared},
	}
	GetStore().LockGlobalSaveBranches(gid, dtmcli.StatusPrepared, bs, -1)
}

// (c) effective timeout comes from Options (5s), not the zero top-level field
// nor the global 35s default: +10s rejects the submit with the exact reason
// and zero confirm calls; +3s accepts it.
func TestSubmitTimeoutUsesOptionsValue(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()

	gidReject := dtmimp.GetFuncName() + "_reject"
	savePreparedLikeSQL(t, gidReject, "tcc", ts)
	withForward(10, func() {
		r := svcSubmit(newSubmitRequest(gidReject, "tcc"))
		err, ok := r.(error)
		assert.True(t, ok)
		assert.True(t, errors.Is(err, dtmcli.ErrFailure))
		assert.Contains(t, err.Error(), dtmcli.StatusAborting)
	})
	rejected := GetTransGlobal(gidReject)
	assert.Equal(t, dtmcli.StatusAborting, rejected.Status)
	assert.Equal(t, "Timeout after 5 seconds", rejected.RollbackReason)
	assert.Equal(t, 0, hits.count(dtmimp.OpConfirm))

	gidAccept := dtmimp.GetFuncName() + "_accept"
	savePreparedLikeSQL(t, gidAccept, "tcc", ts)
	withForward(3, func() {
		assert.Nil(t, svcSubmit(newSubmitRequest(gidAccept, "tcc")))
	})
	assert.Equal(t, dtmcli.StatusSucceed, getStoredStatus(gidAccept))
	assert.Equal(t, 1, hits.count(dtmimp.OpConfirm))
}

// (d) the first submit fails confirm with 500 and parks in submitted with the
// branch still prepared; a duplicate submit re-drives the same stored branch
// to success, and the global never reaches succeed before the branch.
func TestDuplicateSubmitRedrivesStoredBranches(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)

	hits.setFailNext(dtmimp.OpConfirm, http.StatusInternalServerError)
	r := svcSubmit(newSubmitRequest(gid, "tcc"))
	assert.NotNil(t, r)
	assert.Equal(t, dtmcli.StatusSubmitted, getStoredStatus(gid))
	assert.Equal(t, []string{dtmcli.StatusPrepared, dtmcli.StatusPrepared}, branchStatuses(gid))

	assert.Nil(t, svcSubmit(newSubmitRequest(gid, "tcc")))
	assert.Equal(t, dtmcli.StatusSucceed, getStoredStatus(gid))
	assert.Equal(t, []string{dtmcli.StatusPrepared, dtmcli.StatusSucceed}, branchStatuses(gid))
	assert.Equal(t, 2, hits.count(dtmimp.OpConfirm))
}

// (e) abort loses to a concurrent submit: the submit parks in submitted
// (confirm is ongoing), and the abort conflict carries "submitted".
func TestAbortLosesToSubmit(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)

	hits.setFailNext(dtmimp.OpConfirm, http.StatusTooEarly)
	assert.True(t, errors.Is(svcSubmit(newSubmitRequest(gid, "tcc")).(error), dtmcli.ErrOngoing))
	assert.Equal(t, dtmcli.StatusSubmitted, getStoredStatus(gid))

	r := svcAbort(newSubmitRequest(gid, "tcc"))
	err, ok := r.(error)
	assert.True(t, ok)
	assert.True(t, errors.Is(err, dtmcli.ErrFailure))
	assert.Contains(t, err.Error(), dtmcli.StatusSubmitted)
}

// (f) abort arrives while the cron has already moved prepared->aborting:
// idempotent success, and the abort continues the rollback to failed.
func TestAbortIdempotentAfterCronTimeout(t *testing.T) {
	ts, hits := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)

	hits.setFailNext(dtmimp.OpCancel, http.StatusTooEarly)
	cron := GetTransGlobal(gid)
	withForward(40, func() {
		// the ongoing cancel makes Process return ErrOngoing while the global
		// stays in aborting, waiting for the next cron/abort to retry.
		assert.True(t, errors.Is(cron.Process(GetStore().FindBranches(gid)), dtmcli.ErrOngoing))
	})
	assert.Equal(t, dtmcli.StatusAborting, getStoredStatus(gid))

	r := svcAbort(newSubmitRequest(gid, "tcc"))
	assert.Nil(t, r)
	assert.Equal(t, dtmcli.StatusFailed, getStoredStatus(gid))
	assert.Equal(t, 2, hits.count(dtmimp.OpCancel)) // one ongoing attempt + the abort-driven one
}

// (g) two processors both finish confirm then race the terminal transition;
// the late one is idempotent, returns nil and leaves the global succeed.
func TestTerminalTransitionIdempotent(t *testing.T) {
	ts, _ := newBranchServer()
	defer ts.Close()
	gid := dtmimp.GetFuncName()
	newPreparedGlobal(t, gid, "tcc", ts)
	assert.Nil(t, svcSubmit(newSubmitRequest(gid, "tcc")))
	// global is succeed now and its confirm branch is succeed.
	assert.Equal(t, dtmcli.StatusSucceed, getStoredStatus(gid))

	// a stale submitted copy re-runs the whole ProcessOnce.
	stale := GetTransGlobal(gid)
	stale.Status = dtmcli.StatusSubmitted
	assert.Nil(t, stale.Process(GetStore().FindBranches(gid)))
	assert.Equal(t, dtmcli.StatusSucceed, getStoredStatus(gid))
}

func getStoredStatus(gid string) string {
	return GetTransGlobal(gid).Status
}

func branchStatuses(gid string) []string {
	statuses := []string{}
	for _, b := range GetStore().FindBranches(gid) {
		statuses = append(statuses, b.Status)
	}
	return statuses
}
