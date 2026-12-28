// @file reset_rotation_test.go
// @project redis-GunYu
// @module store
// @description Exercise reset at AOF rotation and final close boundaries.
// @logic Pause real file callbacks and verify cleanup before directory reuse.
// @dependencies pkg/store, testify/require
// @index_tags reset, rotation, recovery
// @author holic512
package store

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

func resetStore(t *testing.T, segments ...string) *Storer {
	t.Helper()
	base := t.TempDir()
	dir := filepath.Join(base, "run")
	require.NoError(t, os.Mkdir(dir, 0700))
	offset := int64(100)
	for _, data := range segments {
		writeTestAofSegment(t, dir, offset, data)
		offset += int64(len(data))
	}
	s := NewStorer("src", base, 1<<20, headerSize+2, config.FlushPolicy{})
	t.Cleanup(func() { _ = s.Close() })
	require.NoError(t, s.SetRunId("run"))
	return s
}

// Start reset with a handle paused inside its file lock. Detach must succeed,
// but opening a new snapshot before the callback returns is unsafe.
func resetWhilePaused(t *testing.T, s *Storer, paused usync.WaitCloser, release func(), check func()) *RdbWriter {
	t.Helper()
	done := make(chan error, 1)
	var rw *RdbWriter
	go func() {
		var err error
		rw, err = s.GetRdbWriter(bytes.NewReader([]byte("rdb")), 105, 3)
		done <- err
	}()
	// Wait for the reset to actually request close on the paused handle.
	require.Eventually(t, paused.IsClosed, resetTimeout, time.Millisecond)
	if check != nil {
		check()
	}
	select {
	case err := <-done:
		t.Fatalf("reset returned with a file operation still in progress: %v", err)
	default:
	}
	release()
	awaitReset(t, done, "GetRdbWriter during rotation")
	t.Cleanup(func() { _ = rw.Close() })
	return rw
}

func TestResetDataSetStopsWriterWhileClosingOlderReader(t *testing.T) {
	s := resetStore(t, "abc")
	aw, err := s.GetAofWritter(bytes.NewReader(nil), 103)
	require.NoError(t, err)
	defer aw.Close()
	seg := s.getDataSet().FindAof(103)
	tail, err := s.GetReader(103, false)
	require.NoError(t, err)
	defer tail.Close()
	require.EqualValues(t, 2, seg.Ref())
	rd, err := s.GetReader(100, false)
	require.NoError(t, err)
	defer rd.Close()
	rd.aof.mux.Lock()
	var once sync.Once
	unlock := func() { once.Do(rd.aof.mux.Unlock) }
	defer unlock()
	rw := resetWhilePaused(t, s, rd.aof.wait, unlock, func() {
		// These bytes would normally rotate the writer to 106.
		require.ErrorIs(t, aw.write([]byte("DEF")), io.EOF)
		require.NoFileExists(t, aofFilePath(s.dir, 106))
	})
	requireResetClosed(t, rd.aof.wait)
	requireResetClosed(t, aw.wait)
	requireResetClosed(t, tail.aof.wait)
	require.Zero(t, seg.Ref()) // the trimmed tail released both its reader and writer

	rw.Start()
	ctx, cancel := context.WithTimeout(context.Background(), resetTimeout)
	defer cancel()
	require.NoError(t, rw.Wait(ctx))
	require.NoError(t, ctx.Err())
	require.ErrorIs(t, aw.write([]byte("ghiJK")), io.EOF)
	require.NoFileExists(t, aofFilePath(s.dir, 109))
	reopened := NewStorer("src", s.baseDir, 1<<20, headerSize+2, config.FlushPolicy{})
	defer reopened.Close()
	require.NoError(t, reopened.SetRunId("run"))
	require.EqualValues(t, 105, reopened.LatestOffset())
}

// A gate is released on test failure too, so observer callbacks cannot strand
// a goroutine inside a file lock when an assertion fails.
func resetGate(t *testing.T) (pause, await, release func()) {
	t.Helper()
	entered, resume := make(chan struct{}), make(chan struct{})
	var enter, leave sync.Once
	release = func() { leave.Do(func() { close(resume) }) }
	pause = func() {
		enter.Do(func() { close(entered) })
		<-resume
	}
	await = func() {
		t.Helper()
		select {
		case <-entered:
		case <-time.After(resetTimeout):
			t.Fatal("did not reach rotation boundary")
		}
	}
	return
}

func TestResetDataSetWaitsForRotatingWriter(t *testing.T) {
	for _, stage := range []string{"before_open", "before_registration"} {
		t.Run(stage, func(t *testing.T) {
			s := resetStore(t, "abc")
			aw, err := s.GetAofWritter(bytes.NewReader(nil), 103)
			require.NoError(t, err)
			defer aw.Close()
			seg := s.getDataSet().FindAof(103)
			pause, await, release := resetGate(t)
			defer release()
			observer := *aw.observer.Load()
			var opened atomic.Bool
			aw.SetObserver(&observerProxy{
				write: observer.Write,
				close: func(args ...interface{}) {
					observer.Close(args...)
					if stage == "before_open" {
						pause()
					}
				},
				open: func(args ...interface{}) {
					opened.Store(true)
					if stage == "before_registration" {
						pause()
					}
					observer.Open(args...)
				},
			})
			done := make(chan error, 1)
			go func() { done <- aw.write([]byte("DEF")) }()
			await()
			require.Zero(t, seg.Ref())
			resetWhilePaused(t, s, aw.wait, release, nil)
			awaitReset(t, done, "writer rotation")
			requireResetClosed(t, aw.wait)
			require.Equal(t, stage == "before_registration", opened.Load())
			require.NoFileExists(t, aofFilePath(s.dir, 106))
		})
	}
}

type pausedLastSeg struct {
	aofStorer
	pause func()
}

func (p pausedLastSeg) lastSeg() int64 {
	p.pause()
	return p.aofStorer.lastSeg()
}

func TestResetDataSetStopsRotatingReader(t *testing.T) {
	for _, stage := range []string{"at_eof", "before_successor_registration"} {
		t.Run(stage, func(t *testing.T) {
			s := resetStore(t, "abc", "def", "OLD")
			old := s.getDataSet()
			rd, err := s.GetReader(103, false)
			require.NoError(t, err)
			defer rd.Close()
			defer rd.aof.Close()
			pause, await, release := resetGate(t)
			defer release()
			if stage == "at_eof" {
				rd.aof.aof = pausedLastSeg{rd.aof.aof, pause}
			}
			var opened atomic.Bool
			observer := *rd.aof.observer.Load()
			rd.aof.SetObserver(&observerProxy{
				close: observer.Close,
				open: func(args ...interface{}) {
					opened.Store(true)
					if stage == "before_successor_registration" {
						pause() // Neither segment currently references this reader.
					}
					observer.Open(args...)
				},
			})
			rd.aof.Start()
			await()
			buf := make([]byte, 3)
			_, err = io.ReadFull(rd.IoReader(), buf)
			require.NoError(t, err)
			require.Equal(t, "def", string(buf))
			resetWhilePaused(t, s, rd.aof.wait, release, nil)
			requireResetClosed(t, rd.aof.wait)
			require.Equal(t, stage == "before_successor_registration", opened.Load())
			require.Zero(t, old.FindAof(103).Ref())
			require.Zero(t, old.FindAof(106).Ref())
			n, err := rd.IoReader().Read(buf)
			require.Zero(t, n, "old successor leaked to the output pipe")
			require.ErrorIs(t, err, io.EOF)
		})
	}
}

func TestResetDataSetWaitsForConcurrentClose(t *testing.T) {
	s := resetStore(t)
	rw, err := s.GetRdbWriter(bytes.NewReader(nil), 105, 3)
	require.NoError(t, err)
	old := s.getDataSet()
	dir := s.dir
	pause, await, release := resetGate(t)
	defer release()
	observer := *rw.observer.Load()
	rw.SetObserver(&observerProxy{close: func(args ...interface{}) {
		observer.Close(args...)
		pause() // No longer indexed, but the temporary file is still in use.
	}})
	closed := make(chan error, 1)
	go func() { closed <- rw.Close() }()
	await()
	require.Nil(t, old.GetRdb())
	done := make(chan error, 1)
	go func() { done <- s.DelRunId("run") }()
	require.Eventually(t, func() bool { return s.getDataSet() != old }, resetTimeout, time.Millisecond)
	select {
	case err := <-done:
		t.Fatalf("DelRunId returned during concurrent close: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	require.DirExists(t, dir)
	release()
	awaitReset(t, done, "DelRunId while RDB close is in progress")
	requireResetClosed(t, rw.wait)
	awaitReset(t, closed, "RDB close")
	require.NoDirExists(t, dir)
}
