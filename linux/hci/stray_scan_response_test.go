package hci

import (
	"io"
	"sync"
	"testing"
	"time"

	"github.com/go-ble/ble"
)

// fakeSocket plays the controller: every command gets a successful
// Command Complete, and tests can inject events.
type fakeSocket struct {
	events chan []byte
	closed chan struct{}
	once   sync.Once
	mu     sync.Mutex
	cmds   int
}

func newFakeSocket() *fakeSocket {
	return &fakeSocket{events: make(chan []byte), closed: make(chan struct{})}
}

func (f *fakeSocket) Read(b []byte) (int, error) {
	select {
	case e := <-f.events:
		return copy(b, e), nil
	case <-f.closed:
		return 0, io.EOF
	}
}

func (f *fakeSocket) Write(b []byte) (int, error) {
	if b[0] == pktTypeCommand {
		f.mu.Lock()
		f.cmds++
		f.mu.Unlock()
		go f.push(cmdComplete(b[1], b[2]))
	}
	return len(b), nil
}

func (f *fakeSocket) Close() error { f.once.Do(func() { close(f.closed) }); return nil }

func (f *fakeSocket) commands() int { f.mu.Lock(); defer f.mu.Unlock(); return f.cmds }

func (f *fakeSocket) push(e []byte) {
	select {
	case f.events <- e:
	case <-f.closed:
	}
}

// inject delivers e and returns after sktLoop has finished handling it: the
// channel is unbuffered, so the NOP Command Complete behind it can only be
// read once e has been processed. A NOP Command Complete never touches h.err.
func (f *fakeSocket) inject(e []byte) {
	f.push(e)
	f.push(cmdComplete(0, 0))
}

func cmdComplete(lo, hi byte) []byte {
	return []byte{pktTypeEvent, 0x0E, 0x04, 0x01, lo, hi, 0x00}
}

type report struct {
	evtType byte
	addr    [6]byte // display order
	data    []byte
}

// advReport builds one LE Advertising Report event holding the given reports
// (random addresses), laid out as in the spec: one array per field.
func advReport(rs ...report) []byte {
	p := []byte{0x02, byte(len(rs))}
	for _, r := range rs {
		p = append(p, r.evtType)
	}
	for range rs {
		p = append(p, 0x01) // random address
	}
	for _, r := range rs {
		for i := 5; i >= 0; i-- {
			p = append(p, r.addr[i])
		}
	}
	for _, r := range rs {
		p = append(p, byte(len(r.data)))
	}
	for _, r := range rs {
		p = append(p, r.data...)
	}
	for range rs {
		p = append(p, 0xC0) // RSSI
	}
	return append([]byte{pktTypeEvent, 0x3E, byte(len(p))}, p...)
}

var (
	stray = [6]byte{0x6f, 0x67, 0xa3, 0x9a, 0x28, 0x8a}
	car   = [6]byte{0x40, 0x11, 0x22, 0x33, 0x44, 0x55}
	flags = []byte{0x02, 0x01, 0x06}
	name  = []byte{0x04, 0x09, 'S', 'x', 'C'} // Complete Local Name "SxC"
)

// newTestHCI returns an HCI wired to a fake socket with the event handlers
// Init registers for scanning. Call the returned func to stop it.
func newTestHCI(t *testing.T, ah ble.AdvHandler) (*HCI, *fakeSocket, func()) {
	t.Helper()
	h, err := NewHCI()
	if err != nil {
		t.Fatal(err)
	}
	h.evth[0x3E] = h.handleLEMeta
	h.evth[0x0E] = h.handleCommandComplete
	h.evth[0x0F] = h.handleCommandStatus
	h.subh[0x02] = h.handleLEAdvertisingReport
	s := newFakeSocket()
	h.skt = s
	h.setAllowedCommands(1)
	go h.sktLoop()
	if ah == nil {
		ah = func(ble.Advertisement) {}
	}
	h.SetAdvHandler(ah)
	return h, s, func() { s.Close() }
}

func waitForName(t *testing.T, got <-chan ble.Advertisement, want string) ble.Advertisement {
	t.Helper()
	deadline := time.After(2 * time.Second)
	for {
		select {
		case a := <-got:
			if a.LocalName() == want {
				return a
			}
		case <-deadline:
			t.Fatalf("advertisement with name %q never delivered", want)
		}
	}
}

// The field failure: a scan response whose advertisement was never seen is
// the last report, handled just after the scan was stopped. Every later
// Scan/Dial then failed without reaching the adapter until the process
// restarted.
func TestStrayScanResponseAfterStopDoesNotBlockLaterCommands(t *testing.T) {
	h, s, stop := newTestHCI(t, nil)
	defer stop()
	if err := h.Scan(false); err != nil {
		t.Fatal(err)
	}
	if err := h.StopScanning(); err != nil {
		t.Fatal(err)
	}
	s.inject(advReport(report{evtTypScanRsp, stray, nil}))
	for i := 0; i < 3; i++ {
		before := s.commands()
		if err := h.Scan(false); err != nil {
			t.Fatalf("Scan #%d after stray scan response: %v", i, err)
		}
		if s.commands() != before+1 {
			t.Fatalf("Scan #%d did not reach the adapter", i)
		}
		if err := h.StopScanning(); err != nil {
			t.Fatalf("StopScanning #%d: %v", i, err)
		}
	}
}

// A stray scan response is skipped, not the rest of its event: a valid
// advertisement in the same event is still delivered.
func TestStrayScanResponseSkipsOnlyThatReport(t *testing.T) {
	got := make(chan ble.Advertisement, 4)
	h, s, stop := newTestHCI(t, func(a ble.Advertisement) { got <- a })
	defer stop()
	if err := h.Scan(false); err != nil {
		t.Fatal(err)
	}
	s.inject(advReport(
		report{evtTypScanRsp, stray, nil},
		report{evtTypAdvInd, car, append(append([]byte{}, flags...), name...)},
	))
	waitForName(t, got, "SxC")
}

// Regression guard: a scan response that does match is still merged into the
// advertisement delivered to the handler.
func TestMatchedScanResponseIsMerged(t *testing.T) {
	got := make(chan ble.Advertisement, 4)
	h, s, stop := newTestHCI(t, func(a ble.Advertisement) { got <- a })
	defer stop()
	if err := h.Scan(false); err != nil {
		t.Fatal(err)
	}
	s.inject(advReport(report{evtTypAdvInd, car, flags}))
	s.inject(advReport(report{evtTypScanRsp, car, name}))
	waitForName(t, got, "SxC")
}

// With duplicate filtering the controller may report a device's SR before its
// AD. The AD must still be delivered with the SR's data, e.g. the local name.
func TestScanResponseBeforeAdvertisementIsMerged(t *testing.T) {
	got := make(chan ble.Advertisement, 4)
	h, s, stop := newTestHCI(t, func(a ble.Advertisement) { got <- a })
	defer stop()
	if err := h.Scan(false); err != nil {
		t.Fatal(err)
	}
	s.inject(advReport(report{evtTypScanRsp, car, name}))
	s.inject(advReport(report{evtTypAdvInd, car, flags}))
	a := waitForName(t, got, "SxC")
	if !a.Connectable() {
		t.Fatal("merged advertisement is not connectable")
	}
}

// Two early SRs from one device: the AD gets the newest, and none is left
// over to be attached to a later AD from that device.
func TestNewestEarlyScanResponseWins(t *testing.T) {
	got := make(chan ble.Advertisement, 8)
	h, s, stop := newTestHCI(t, func(a ble.Advertisement) { got <- a })
	defer stop()
	if err := h.Scan(false); err != nil {
		t.Fatal(err)
	}
	s.inject(advReport(report{evtTypScanRsp, car, []byte{0x04, 0x09, 'O', 'l', 'd'}}))
	s.inject(advReport(report{evtTypScanRsp, car, name}))
	s.inject(advReport(report{evtTypAdvInd, car, flags}))
	waitForName(t, got, "SxC")
	s.inject(advReport(report{evtTypAdvInd, car, flags}))
	select {
	case a := <-got:
		if n := a.LocalName(); n != "" {
			t.Fatalf("second advertisement got a leftover scan response %q", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("second advertisement never delivered")
	}
}

// Any other event handler error (here: an LE meta sub-event nobody handles)
// must not block the command path either.
func TestUnhandledLEMetaEventDoesNotBlockLaterCommands(t *testing.T) {
	h, s, stop := newTestHCI(t, nil)
	defer stop()
	s.inject([]byte{pktTypeEvent, 0x3E, 0x02, 0x3F, 0x00})
	if err := h.Scan(false); err != nil {
		t.Fatalf("Scan after unhandled LE meta event: %v", err)
	}
}
