package main

import (
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// proc is a server or worker process that can be killed or frozen and started again.
type proc struct {
	name string
	path string
	env  []string

	mu    sync.Mutex
	cmd   *exec.Cmd
	lives int
	dead  bool
	log   *os.File
}

// id is different for each life of the process, so an old claim is never mistaken for a new one.
func (p *proc) id() string { return fmt.Sprintf("%s.%d", p.name, p.lives) }

func (p *proc) start() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd != nil && !p.dead {
		return nil
	}
	p.lives++
	p.dead = false
	p.cmd = exec.Command(p.path, "server") //nolint:gosec // our own binaries
	p.cmd.Env = append(append(os.Environ(), p.env...), "CRASHTEST_WORKER="+p.id())
	p.cmd.Stdout, p.cmd.Stderr = p.log, p.log
	return p.cmd.Start()
}

// kill ends the process the way a power cut would and returns the ID it had.
func (p *proc) kill() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.dead {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		p.dead = true
	}
	return p.id()
}

func (p *proc) freeze(d time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dead {
		return
	}
	_ = p.cmd.Process.Signal(syscall.SIGSTOP)
	time.Sleep(d)
	_ = p.cmd.Process.Signal(syscall.SIGCONT)
}

func newProc(dir, name, path string, env ...string) (*proc, error) {
	log, err := os.Create(filepath.Join(dir, name+".log")) //nolint:gosec // a temporary directory
	return &proc{name: name, path: path, env: env, log: log}, err
}

func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer func() { _ = l.Close() }()
	return l.Addr().(*net.TCPAddr).Port, nil
}
