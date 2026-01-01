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
}

var cfg config

func main() {
	flags := flag.NewFlagSet("main", flag.ContinueOnError)
	flags.BoolVar(&cfg.clientMode, "client", false, "client mode")
	flags.BoolVar(&cfg.serverMode, "server", false, "server mode")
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
		conn, err := net.Dial("tcp", ":8888")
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
					nc, err := net.Dial("tcp", ":8888")
					if err != nil {
						conn.Close()
						panic(err)
					}
					pc, err := net.Dial("tcp", ":3000")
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
					shutdown := make(chan bool)
					var wg sync.WaitGroup
					go func(t net.Conn, p net.Conn, s chan bool) {
						buf := make([]byte, 4096)
						for {
							select {
							case <-s:
								wg.Done()
								t.Close()
								return
							default:
								n, err := t.Read(buf)
								if err != nil {
									if errors.Is(err, io.EOF) {
										s <- true
										return
									}
									panic(err)
								}
								_, err = p.Write(buf[:n])
								if err != nil {
									panic(err)
								}
							}
						}
					}(nc, pc, shutdown)
					go func(t net.Conn, p net.Conn, s chan bool) {
						buf := make([]byte, 4096)
						for {
							select {
							case <-s:
								wg.Done()
								p.Close()
								return
							default:
								n, err := p.Read(buf)
								if err != nil {
									if errors.Is(err, io.EOF) {
										s <- true
										return
									}
									panic(err)
								}
								_, err = t.Write(buf[:n])
								if err != nil {
									panic(err)
								}
							}
						}
					}(nc, pc, shutdown)
					<-shutdown
					wg.Wait()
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
					shutdown := make(chan bool)
					var wg sync.WaitGroup
					fmt.Printf("recieved tunnel for connection id: %d\n", id)
					go func(t net.Conn, p net.Conn, s chan bool) {
						buf := make([]byte, 4096)
						for {
							select {
							case <-s:
								wg.Done()
								t.Close()
								return
							default:
								n, err := t.Read(buf)
								if err != nil {
									if errors.Is(err, io.EOF) {
										s <- true
										return
									}
									panic(err)
								}
								_, err = p.Write(buf[:n])
								if err != nil {
									panic(err)
								}
							}
						}
					}(entry.tunnelConn, entry.clientConn, shutdown)
					go func(t net.Conn, p net.Conn, s chan bool) {
						buf := make([]byte, 4096)
						for {
							select {
							case <-s:
								wg.Done()
								p.Close()
								return
							default:
								n, err := p.Read(buf)
								if err != nil {
									if errors.Is(err, io.EOF) {
										s <- true
										return
									}
									panic(err)
								}
								_, err = t.Write(buf[:n])
								if err != nil {
									panic(err)
								}
							}
						}
					}(entry.tunnelConn, entry.clientConn, shutdown)
					<-shutdown
					wg.Wait()
					fmt.Printf("shutdown connection id: %d\n", id)
				} else {
					c.Write([]byte("invalid header id"))
					c.Close()
				}
			}(conn)
		}
	}
}
