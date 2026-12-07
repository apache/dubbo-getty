/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package getty

import (
	"errors"
	"net"
	"sync"
	"testing"
	"time"
)

type rawBytesReadWriter struct{}

func (rawBytesReadWriter) Read(_ Session, data []byte) (any, int, error) {
	if len(data) == 0 {
		return nil, 0, nil
	}
	cp := make([]byte, len(data))
	copy(cp, data)
	return cp, len(data), nil
}

func (rawBytesReadWriter) Write(_ Session, pkg any) ([]byte, error) {
	b, _ := pkg.([]byte)
	return b, nil
}

type noopRaceEventListener struct{}

func (noopRaceEventListener) OnOpen(_ Session) error     { return nil }
func (noopRaceEventListener) OnError(_ Session, _ error) {}
func (noopRaceEventListener) OnClose(_ Session)          {}
func (noopRaceEventListener) OnMessage(_ Session, _ any) {}
func (noopRaceEventListener) OnCron(_ Session)           {}

// TestSessionConnAndStatRaceWithGC verifies that reading session connection
// metadata (Conn, gettyConn, Stat) concurrently with session.gc() is race-free.
func TestSessionConnAndStatRaceWithGC(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer func() { _ = ln.Close() }()

	type acceptRes struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptRes, 1)
	go func() {
		c, acceptErr := ln.Accept()
		accepted <- acceptRes{conn: c, err: acceptErr}
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer func() { _ = clientConn.Close() }()

	res := <-accepted
	if res.err != nil {
		t.Fatalf("accept failed: %v", res.err)
	}
	serverConn := res.conn
	defer func() { _ = serverConn.Close() }()

	ss := newTCPSession(serverConn, newServer(TCP_SERVER)).(*session)
	ss.stop()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_ = ss.Conn()
			_ = ss.gettyConn()
			_ = ss.Stat()
			_ = ss.ReadTimeout()
			_ = ss.WriteTimeout()
		}
	}()
	go func() {
		defer wg.Done()
		ss.gc()
	}()
	wg.Wait()
}

// TestSessionWritePkgRaceWithGC verifies that concurrent WritePkg, WriteBytes,
// WriteBytesArray, and session.gc() do not data-race on s.Connection or t.conn.
func TestSessionWritePkgRaceWithGC(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer func() { _ = ln.Close() }()

	type acceptRes struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptRes, 1)
	go func() {
		c, acceptErr := ln.Accept()
		accepted <- acceptRes{conn: c, err: acceptErr}
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer func() { _ = clientConn.Close() }()

	// Drain client side so writes don't stall on socket buffers.
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, readErr := clientConn.Read(buf); readErr != nil {
				return
			}
		}
	}()

	res := <-accepted
	if res.err != nil {
		t.Fatalf("accept failed: %v", res.err)
	}
	serverConn := res.conn
	defer func() { _ = serverConn.Close() }()

	ss := newTCPSession(serverConn, newServer(TCP_SERVER)).(*session)
	ss.SetWriter(rawBytesReadWriter{})

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		payload := []byte("ping")
		for i := 0; i < 200; i++ {
			_, _, _ = ss.WritePkg(payload, 50*time.Millisecond)
			_, _ = ss.WriteBytes(payload)
			_, _ = ss.WriteBytesArray(payload, payload)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = ss.Conn()
			_ = ss.Stat()
		}
	}()
	go func() {
		defer wg.Done()
		ss.stop()
		ss.gc()
	}()
	wg.Wait()
}

// TestUDPSessionConnAndStatRaceWithGC verifies that reading UDP session
// connection metadata concurrently with session.gc() is race-free.
func TestUDPSessionConnAndStatRaceWithGC(t *testing.T) {
	udpConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("listen udp failed: %v", err)
	}
	defer func() { _ = udpConn.Close() }()

	ss := newUDPSession(udpConn, newServer(UDP_ENDPOINT)).(*session)
	ss.stop()

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 1000; i++ {
			_ = ss.Conn()
			_ = ss.gettyConn()
			_ = ss.Stat()
		}
	}()
	go func() {
		defer wg.Done()
		ss.gc()
	}()
	wg.Wait()
}

// TestServerStopRaceWithAccept verifies that server.stop() does not race with
// an active accept() loop and still clears Listener() after Close().
func TestServerStopRaceWithAccept(t *testing.T) {
	s := newServer(TCP_SERVER, WithLocalAddress("127.0.0.1:0"))
	s.RunEventLoop(func(sess Session) error {
		return errors.New("reject test session")
	})
	if ln := s.Listener(); ln != nil {
		if c, err := net.Dial("tcp", ln.Addr().String()); err == nil {
			_ = c.Close()
		}
	}
	s.Close()
	if s.Listener() != nil {
		t.Fatalf("expected Listener() to be nil after Close()")
	}
}

// TestUDPServerStopRaceAndClearsPacketConn verifies that concurrent PacketConn()
// queries and Close() on a UDP_ENDPOINT server are race-free and that
// PacketConn() returns nil after Close().
func TestUDPServerStopRaceAndClearsPacketConn(t *testing.T) {
	s := newServer(UDP_ENDPOINT, WithLocalAddress("127.0.0.1:0"))
	s.RunEventLoop(func(sess Session) error {
		sess.SetPkgHandler(rawBytesReadWriter{})
		sess.SetEventListener(noopRaceEventListener{})
		sess.SetReadTimeout(20 * time.Millisecond)
		sess.SetWriteTimeout(20 * time.Millisecond)
		return nil
	})
	if s.PacketConn() == nil {
		t.Fatalf("expected PacketConn() to be non-nil while UDP server is running")
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			_ = s.PacketConn()
		}
	}()
	go func() {
		defer wg.Done()
		s.Close()
	}()
	wg.Wait()

	s.Close()
	if s.PacketConn() != nil {
		t.Fatalf("expected PacketConn() to be nil after Close()")
	}
}

// TestTCPSessionReadWriteTimeoutCloseRace simulates high-concurrency TCP
// read/write/timeout/counter/stat operations (80+ requests) interleaved with
// idempotent Close() and gc(), covering the concurrent paths reported in #145.
func TestTCPSessionReadWriteTimeoutCloseRace(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	defer func() { _ = ln.Close() }()

	// Peer goroutine echoes data back so the session exercises concurrent recv() and Send().
	peerDone := make(chan struct{})
	go func() {
		defer close(peerDone)
		peerConn, acceptErr := ln.Accept()
		if acceptErr != nil {
			return
		}
		defer func() { _ = peerConn.Close() }()
		buf := make([]byte, 1024)
		for {
			n, readErr := peerConn.Read(buf)
			if n > 0 {
				_, _ = peerConn.Write(buf[:n])
			}
			if readErr != nil {
				return
			}
		}
	}()

	clientConn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	ss := newTCPSession(clientConn, newServer(TCP_SERVER)).(*session)
	ss.SetPkgHandler(rawBytesReadWriter{})
	ss.SetEventListener(noopRaceEventListener{})
	ss.SetReadTimeout(20 * time.Millisecond)
	ss.SetWriteTimeout(20 * time.Millisecond)
	ss.SetCronPeriod(10)
	ss.SetWaitTime(10 * time.Millisecond)
	ss.run()

	const numRequests = 84
	var wg sync.WaitGroup

	// Concurrent writers performing 84 requests with timeout updates.
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			payload := []byte("dubbo-getty-145-req")
			for i := 0; i < numRequests/4; i++ {
				timeout := time.Duration(10+(i%5)*5) * time.Millisecond
				_, _, _ = ss.WritePkg(payload, timeout)
				if i%3 == 0 {
					ss.SetReadTimeout(timeout)
					ss.SetWriteTimeout(timeout)
				}
			}
		}(w)
	}

	// Concurrent metadata, timeout, counter, and stat readers.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < numRequests; i++ {
			_ = ss.ReadTimeout()
			_ = ss.WriteTimeout()
			_ = ss.Stat()
			_ = ss.Conn()
			_ = ss.GetActive()
			_ = ss.ID()
			_ = ss.LocalAddr()
			_ = ss.RemoteAddr()
			ss.IncWritePkgNum()
			ss.IncReadPkgNum()
		}
	}()

	// Interleave multiple idempotent Close() calls while requests are in flight.
	for c := 0; c < 3; c++ {
		wg.Add(1)
		go func(delay time.Duration) {
			defer wg.Done()
			time.Sleep(delay)
			ss.Close()
		}(time.Duration(c+1) * 2 * time.Millisecond)
	}

	wg.Wait()
	ss.Close()
	if !ss.IsClosed() {
		t.Fatalf("expected session to be closed")
	}

	// Wait briefly for handlePackage goroutine to exit and run gc().
	deadline := time.Now().Add(2 * time.Second)
	for ss.grNum.Load() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	<-peerDone
}
