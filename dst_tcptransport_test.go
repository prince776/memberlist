package memberlist

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prince776/go-dst-kit/dst"
)

// tcpTransport is a memberlist Transport with no UDP: each packet is a
// short TCP exchange, dial, write, close, as dskit's TCPTransport does
// (DST.md 20, A11). Loss becomes connect timeouts and resets, and a
// WriteTo to an unreachable node blocks its caller (gossip, the probe)
// for up to the dial timeout. A connection's first byte says which it
// is: a packet (then the sender's address, so replies go to its
// listener, then the payload to EOF) or a stream.
type tcpTransport struct {
	w        *dst.World
	ip       string
	port     int
	timeout  time.Duration // a packet's dial and write, each
	ln       net.Listener
	packetCh dst.Chan[*Packet]
	streamCh dst.Chan[net.Conn]
	done     dst.Chan[struct{}] // closed by Shutdown: a hand-off waiting on memberlist gives up
	shutdown atomic.Bool
}

const (
	tcpPacket byte = 'P'
	tcpStream byte = 'S'
)

var _ WorldTransport = (*tcpTransport)(nil)

func newTCPTransport(w *dst.World, ip string, port int, timeout time.Duration) (*tcpTransport, error) {
	ln, err := w.Net().Listen("tcp", net.JoinHostPort(ip, strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	t := &tcpTransport{w: w, ip: ip, port: port, timeout: timeout, ln: ln,
		packetCh: dst.MakeChan[*Packet](w, 0), streamCh: dst.MakeChan[net.Conn](w, 0), done: dst.MakeChan[struct{}](w, 0)}
	w.GoNamed("tcp-transport-accept", t.accept)
	return t, nil
}

func (t *tcpTransport) FinalAdvertiseAddr(string, int) (net.IP, int, error) {
	return net.ParseIP(t.ip).To4(), t.port, nil
}

func (t *tcpTransport) WriteTo(b []byte, addr string) (time.Time, error) {
	ctx, cancel := dst.WithTimeout(t.w, context.Background(), t.timeout)
	defer cancel()
	conn, err := t.w.Net().DialContext(ctx, "tcp", addr)
	if err != nil {
		return t.w.Now(), err
	}
	defer conn.Close()
	from := net.JoinHostPort(t.ip, strconv.Itoa(t.port))
	frame := append([]byte{tcpPacket, byte(len(from))}, from...)
	frame = append(frame, b...)
	_ = conn.SetWriteDeadline(t.w.Now().Add(t.timeout))
	_, err = conn.Write(frame)
	return t.w.Now(), err
}

func (t *tcpTransport) DialTimeout(addr string, timeout time.Duration) (net.Conn, error) {
	ctx := context.Background()
	if timeout != 0 {
		var cancel context.CancelFunc
		ctx, cancel = dst.WithTimeout(t.w, ctx, timeout)
		defer cancel()
	}
	conn, err := t.w.Net().DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if _, err := conn.Write([]byte{tcpStream}); err != nil {
		conn.Close()
		return nil, err
	}
	return conn, nil
}

func (t *tcpTransport) PacketCh() <-chan *Packet       { return t.packetCh.Raw() }
func (t *tcpTransport) StreamCh() <-chan net.Conn      { return t.streamCh.Raw() }
func (t *tcpTransport) PacketChan() dst.Chan[*Packet]  { return t.packetCh }
func (t *tcpTransport) StreamChan() dst.Chan[net.Conn] { return t.streamCh }

func (t *tcpTransport) Shutdown() error {
	if t.shutdown.Swap(true) {
		return nil
	}
	t.done.Close()
	return t.ln.Close()
}

func (t *tcpTransport) accept() {
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.shutdown.Load() {
				return
			}
			t.w.Sleep(5 * time.Millisecond)
			continue
		}
		t.w.GoNamed("tcp-transport-conn", func() { t.serve(conn) })
	}
}

// serve reads a connection's kind and hands it on.
func (t *tcpTransport) serve(conn net.Conn) {
	_ = conn.SetReadDeadline(t.w.Now().Add(t.timeout))
	r := bufio.NewReader(conn)
	kind, err := r.ReadByte()
	if err != nil {
		conn.Close()
		return
	}
	if kind == tcpStream {
		_ = conn.SetReadDeadline(time.Time{})
		var c net.Conn = &peekedConn{Peeked: peekedBytes(r), Conn: conn}
		dst.Select(t.w, dst.OnSend(t.streamCh, c, nil), dst.OnRecv(t.done, func(struct{}, bool) { conn.Close() }))
		return
	}
	defer conn.Close()
	if kind != tcpPacket {
		return
	}
	n, err := r.ReadByte()
	if err != nil {
		return
	}
	from := make([]byte, n)
	if _, err := io.ReadFull(r, from); err != nil {
		return
	}
	buf, err := io.ReadAll(r)
	if err != nil || len(buf) == 0 {
		return
	}
	addr, err := net.ResolveTCPAddr("tcp", string(from))
	if err != nil {
		return
	}
	// memberlist replies to From's address: the sender's listener.
	p := &Packet{Buf: buf, From: &net.UDPAddr{IP: addr.IP, Port: addr.Port}, Timestamp: t.w.Now()}
	dst.Select(t.w, dst.OnSend(t.packetCh, p, nil), dst.OnRecv(t.done, func(struct{}, bool) {}))
}

// peekedBytes is what r has buffered past the kind byte.
func peekedBytes(r *bufio.Reader) []byte {
	b, _ := r.Peek(r.Buffered())
	return append([]byte(nil), b...)
}

func (t *tcpTransport) String() string { return fmt.Sprintf("tcp-only transport %s:%d", t.ip, t.port) }
