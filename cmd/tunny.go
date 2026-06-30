package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"sync"
)

type config struct {
	clientMode bool
	serverMode bool
	tunnelHost string
	tunnelPort int
	url string
}

type server struct {
	l net.Listener
	clientConn net.Conn
	connpool []*poolEntry
	port int
	host string
	mu sync.Mutex
}

func (s *server) listen() error {
	l, err := net.Listen("tcp", fmt.Sprintf("%s:%d", s.host, s.port))
	if err != nil {
		return err
	}
	s.l = l
	s.connpool = make([]*poolEntry, 0)
	for {
		conn, err := l.Accept()
		if err != nil {
			panic(err)
		}
		go s.handleConn(conn)
	}
}

func (s *server) handleConn(c net.Conn) {
}

type header struct {
	kind byte
	action byte
	id int
	error int16
}

var (
	errInvalidSignature = errors.New("invalid signature")
	errNotClientKind = errors.New("not of client kind")
	errNotServerKind = errors.New("not of server kind")
	errInvalidKind = errors.New("not a valid kind")
	errUnknownAction = errors.New("action not recognized")
)

func readHeader(r io.Reader, h *header) error {
	buf := make([]byte, 16)
	_, err := io.ReadAtLeast(r, buf, 10)
	if err != nil {
		return err
	}
	if !(buf[0] == 0xea && buf[1] == 0xbd) {
		return errInvalidSignature
	}
	h.kind = buf[2]
	if !(h.kind == 0x1 || h.kind == 0x2) {
		return errInvalidKind
	}
	h.action = buf[3]
	h.id = int(buf[7]) >> 24 | int(buf[6]) >> 16 | int(buf[5]) >> 8 | int(buf[4])
	h.error = int16(buf[9]) >> 8 | int16(buf[8])
	return nil
}

type poolEntry struct {
	clientConn net.Conn
	tunnelConn net.Conn
}

type tunnel struct {
	a net.Conn
	b net.Conn
	wg sync.WaitGroup
	s chan bool
}

func (t *tunnel) tunnel() {
	go t.pump(t.a, t.b)
	go t.pump(t.b, t.a)
	<-t.s
	t.wg.Wait()
}

func (t *tunnel) pump(a net.Conn, b net.Conn) {
	t.wg.Add(1)
	buf := make([]byte, 4096)
	for {
		select {
		case <-t.s:
			t.wg.Done()
			a.Close()
			return
		default:
			n, err := a.Read(buf)
			if err != nil {
				if errors.Is(err, io.EOF) {
					t.s <- true
					return
				}
				panic(err)
			}
			_, err = b.Write(buf[:n])
			if err != nil {
				panic(err)
			}
		}
	}
}

var cfg config

func main() {
	flags := flag.NewFlagSet("main", flag.ContinueOnError)
	flags.BoolVar(&cfg.clientMode, "client", false, "client mode")
	flags.BoolVar(&cfg.serverMode, "server", false, "server mode")
	flags.StringVar(&cfg.tunnelHost, "tunnel-host", "", "Tunnel server host")
	flags.IntVar(&cfg.tunnelPort, "tunnel-port", 0, "Tunnel server port")
	flags.StringVar(&cfg.url, "url", "", "Tunneling receiver")
	err := flags.Parse(os.Args[1:])
	if err != nil {
		panic(err)
	}
	if cfg.clientMode && cfg.serverMode {
		fmt.Fprint(os.Stderr, "error: only one mode\n")
		os.Exit(1)
	}
	if !cfg.clientMode && !cfg.serverMode {
		fmt.Fprint(os.Stderr, "error: missing mode\n")
		os.Exit(1)
	}
	if cfg.clientMode {
		if cfg.tunnelHost == "" {
			fmt.Fprint(os.Stderr, "error: missing tunnel host\n")
			os.Exit(1)
		}
		if cfg.tunnelPort <= 0 {
			fmt.Fprint(os.Stderr, "error: missing or invalid tunnel port\n")
			os.Exit(1)
		}
		if cfg.url == "" {
			fmt.Fprint(os.Stderr, "error: missing tunnel receiver url\n")
			os.Exit(1)
		}
	}
	if cfg.clientMode {
		hostUrl := fmt.Sprintf("%s:%d", cfg.tunnelHost, cfg.tunnelPort)
		conn, err := net.Dial("tcp", hostUrl)
		if err != nil {
			panic(err)
		}
		h := []byte{0xea, 0xbd, 0x2, 0x1, 0x0, 0x0, 0x0, 0x0}
		w, err := conn.Write(h)
		if err != nil {
			panic(err)
		}
		if w != 8 {
			conn.Close()
			panic("cannot write header")
		}
		for {
			buf := make([]byte, 8)
			_, err := io.ReadAtLeast(conn, buf, 8)
			if err != nil {
				conn.Close()
				panic(err)
			}
			if !(buf[0] == 0xea && buf[1] == 0xbd) {
				conn.Close()
				panic("invalid signature")
			}
			if buf[2] != 0x1 {
				conn.Close()
				panic("not a client header")
			}
			if buf[3] == 0x1 {
				go func() {
					nc, err := net.Dial("tcp", hostUrl)
					if err != nil {
						conn.Close()
						panic(err)
					}
					pc, err := net.Dial("tcp", cfg.url)
					if err != nil {
						nc.Close()
						panic(err)
					}
					h := []byte{0xea, 0xbd, 0x2, 0x2}
					h = append(h, buf[4:]...)
					_, err = nc.Write(h)
					if err != nil {
						panic(err)
					}
					t := tunnel{
						a: nc,
						b: pc,
					}
					t.tunnel()
				}()
			} else {
				conn.Close()
				panic("invalid header id")
			}
		}
	}
	if cfg.serverMode {
		var clientConn net.Conn

		l, err := net.Listen("tcp", ":8888")
		if err != nil {
			panic(err)
		}
		fmt.Println("listening at :8888")
		type poolEntry struct {
			clientConn net.Conn
			tunnelConn net.Conn
		}
		connpool := make([]*poolEntry, 0)
		var connpoolmu sync.Mutex
		for {
			conn, err := l.Accept()
			if err != nil {
				panic(err)
			}
			go func(c net.Conn) {
				buf := make([]byte, 1024)
				_, err := io.ReadAtLeast(c, buf, 8)
				if err != nil {
					panic(err)
				}
				if !(buf[0] == 0xea && buf[1] == 0xbd) {
					c.Write([]byte("not valid signature"))
					c.Close()
					return
				}
				if buf[2] != 0x2 {
					c.Write([]byte("not a client header"))
					c.Close()
					return
				}
				if buf[3] == 0x1 {
					var nextid int
					var mu sync.Mutex

					if clientConn != nil {
						c.Write([]byte("primary connection already established"))
						c.Close()
						return
					}
					clientConn = c
					go func() {
						l, err := net.Listen("tcp", ":8080")
						if err != nil {
							panic(err)
						}
						fmt.Println("listening tunnel at :8080")
						for {
							conn, err := l.Accept()
							if err != nil {
								panic(err)
							}
							mu.Lock()
							nextid++
							id := nextid
							mu.Unlock()
							h := []byte{0xea, 0xbd, 0x1, 0x1}
							for i := range 4 {
								h = append(h, byte(id >> (i * 8) & 0xff))
							}
							w, err := clientConn.Write(h)
							if err != nil {
								panic(err)
							}
							if w != 8 {
								panic("cannot write header")
							}
							connpoolmu.Lock()
							connpool = append(connpool, &poolEntry{
								tunnelConn: conn,
							})
							connpoolmu.Unlock()
							fmt.Printf("sended connection id: %d\n", id)
						}
					}()
				} else if buf[3] == 0x2 {
					if clientConn == nil {
						c.Write([]byte("primary connection not established"))
						c.Close()
						return
					}
					id := int(buf[7]) << 24 | int(buf[6]) << 16 | int(buf[5]) << 8 | int(buf[4])
					if id - 1 < 0 {
						c.Write([]byte("invalid id"))
						c.Close()
						return
					}
					connpoolmu.Lock()
					entry := connpool[id - 1]
					entry.clientConn = c
					connpoolmu.Unlock()
					fmt.Printf("recieved tunnel for connection id: %d\n", id)
					t := &tunnel{
						a: entry.tunnelConn,
						b: entry.clientConn,
					}
					t.tunnel()
					fmt.Printf("shutdown connection id: %d\n", id)
				} else {
					c.Write([]byte("invalid header id"))
					c.Close()
				}
			}(conn)
		}
	}
}
