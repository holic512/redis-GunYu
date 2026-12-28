package store

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/mgtv-tech/redis-GunYu/config"
	usync "github.com/mgtv-tech/redis-GunYu/pkg/sync"
	"github.com/stretchr/testify/require"
)

const resetTimeout = 3 * time.Second

func awaitReset(t *testing.T, done <-chan error, desc string) {
	t.Helper()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(resetTimeout):
		t.Fatalf("timeout waiting for %s (possible deadlock)", desc)
	}
}

func requireResetClosed(t *testing.T, wait usync.WaitCloser) {
	t.Helper()
	select {
	case <-wait.Done():
	default:
		t.Fatal("reset returned before the handle finished closing")
	}
}

func TestResetDataSetDoesNotDeadlockActiveHandles(t *testing.T) {

	t.Run("del_run_id_with_multiple_tailing_aof_readers", func(t *testing.T) {
		base := t.TempDir()
		dir := filepath.Join(base, "run-1")
		require.NoError(t, os.Mkdir(dir, 0700))
		writeTestAofSegment(t, dir, 100, "abc")

		s := NewStorer("source", base, 1<<20, 4096, config.FlushPolicy{})
		t.Cleanup(func() { _ = s.Close() })
		require.NoError(t, s.SetRunId("run-1"))

		oldAof := s.getDataSet().FindAof(100)
		require.NotNil(t, oldAof)

		// Mirror 1 local output reader + 2 follower readers tailing the same AOF segment at EOF.
		const readerCount = 3
		readers := make([]*Reader, readerCount)
		probes := make([]*aofTailWaitProbe, readerCount)

		for i := 0; i < readerCount; i++ {
			rd, err := s.GetReader(100, false)
			require.NoError(t, err)
			require.True(t, rd.IsAof())

			probe := &aofTailWaitProbe{aofStorer: rd.aof.aof, eof: make(chan struct{}, 1)}
			rd.aof.aof = probe

			wait := usync.NewWaitCloser(nil)
			rd.Start(wait)
			readers[i] = rd
			t.Cleanup(func() {
				rd.Close()
				wait.Close(nil)
				wait.WgWait()
			})
			probes[i] = probe

			buf := make([]byte, 3)
			_, err = io.ReadFull(rd.IoReader(), buf)
			require.NoError(t, err)
			require.Equal(t, "abc", string(buf))
		}

		// Wait until every reader is actively polling lastSeg() at EOF.
		for i, probe := range probes {
			select {
			case <-probe.eof:
			case <-time.After(resetTimeout):
				t.Fatalf("reader %d did not reach EOF polling loop", i)
			}
		}

		delDone := make(chan error, 1)
		go func() {
			delDone <- s.DelRunId("run-1")
		}()

		awaitReset(t, delDone, "DelRunId with active tailing AOF readers")

		// Every reader registered on the old segment must be closed (none skipped).
		for _, rd := range readers {
			requireResetClosed(t, rd.aof.wait)
		}
		require.Zero(t, oldAof.Ref())
		require.Empty(t, s.RunId())
	})

	t.Run("get_rdb_writer_reset_with_active_aof_writer", func(t *testing.T) {
		base := t.TempDir()
		s := NewStorer("source", base, 1<<20, 1<<20, config.FlushPolicy{})
		t.Cleanup(func() { _ = s.Close() })
		require.NoError(t, s.SetRunId("run-1"))

		pr, pw := io.Pipe()
		aw, err := s.GetAofWritter(pr, 100)
		require.NoError(t, err)
		oldAof := s.getDataSet().FindAof(100)
		require.EqualValues(t, 1, oldAof.Ref())
		aw.Start()

		stopWrite := make(chan struct{})
		var wg sync.WaitGroup
		t.Cleanup(func() {
			close(stopWrite)
			_ = pw.Close()
			wg.Wait()
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			payload := bytes.Repeat([]byte("a"), 256)
			for {
				select {
				case <-stopWrite:
					_ = pw.Close()
					return
				default:
					if _, err := pw.Write(payload); err != nil {
						return
					}
				}
			}
		}()

		// Wait until AofWriter has ingested at least one chunk.
		require.Eventually(t, func() bool {
			return aw.Right() > 100
		}, resetTimeout, 5*time.Millisecond)

		resetDone := make(chan error, 1)
		var rw *RdbWriter
		go func() {
			var err error
			rw, err = s.GetRdbWriter(bytes.NewReader([]byte("rdb")), 200, 3)
			resetDone <- err
		}()

		awaitReset(t, resetDone, "GetRdbWriter resetDataSet with active AOF writer")
		defer rw.Close()
		requireResetClosed(t, aw.wait)
		require.Zero(t, oldAof.Ref())
	})

	t.Run("del_run_id_with_active_rdb_writer_and_reader", func(t *testing.T) {
		base := t.TempDir()
		s := NewStorer("source", base, 1<<20, 4096, config.FlushPolicy{})
		t.Cleanup(func() { _ = s.Close() })
		require.NoError(t, s.SetRunId("run-1"))

		pr, pw := io.Pipe()
		t.Cleanup(func() { _ = pw.Close() })
		rw, err := s.GetRdbWriter(pr, 200, 16)
		require.NoError(t, err)
		rw.Start()

		// Open an RdbReader against the in-progress .rdb.tmp snapshot so both writer
		// and reader close observers (DelWriter / DelReader) are registered on dataSetRdb.
		rd, err := s.GetReader(190, false)
		require.NoError(t, err)
		require.False(t, rd.IsAof())
		wait := usync.NewWaitCloser(nil)
		rd.Start(wait)
		t.Cleanup(func() {
			rd.Close()
			wait.Close(nil)
			wait.WgWait()
		})

		oldRdb := s.getDataSet().GetRdb()
		require.NotNil(t, oldRdb)
		require.EqualValues(t, 2, oldRdb.Ref())

		delDone := make(chan error, 1)
		go func() {
			delDone <- s.DelRunId("run-1")
		}()

		awaitReset(t, delDone, "DelRunId with active RDB writer and reader")
		requireResetClosed(t, rw.wait)
		requireResetClosed(t, rd.rdb.wait)
		require.Zero(t, oldRdb.Ref())
	})
}
