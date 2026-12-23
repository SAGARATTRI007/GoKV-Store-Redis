package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"strings"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "gokv server address")
	flag.Parse()

	conn, err := net.Dial("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "connect %s: %v\n", *addr, err)
		os.Exit(1)
	}
	defer conn.Close()

	serverReader := bufio.NewReader(conn)

	// One-shot mode: send CLI arguments as a single command.
	if flag.NArg() > 0 {
		line := strings.Join(flag.Args(), " ") + "\n"
		if _, err := io.WriteString(conn, line); err != nil {
			fmt.Fprintf(os.Stderr, "send error: %v\n", err)
			os.Exit(1)
		}
		resp, err := serverReader.ReadString('\n')
		if err != nil {
			fmt.Fprintf(os.Stderr, "read error: %v\n", err)
			os.Exit(1)
		}
		fmt.Print(resp)
		return
	}

	// Interactive REPL mode.
	fmt.Printf("Connected to gokv at %s (type QUIT to exit)\n", *addr)
	stdin := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("gokv> ")
		if !stdin.Scan() {
			break
		}
		line := strings.TrimSpace(stdin.Text())
		if line == "" {
			continue
		}
		if _, err := io.WriteString(conn, line+"\n"); err != nil {
			fmt.Fprintf(os.Stderr, "send error: %v\n", err)
			os.Exit(1)
		}
		resp, err := serverReader.ReadString('\n')
		if err != nil {
			if err != io.EOF {
				fmt.Fprintf(os.Stderr, "read error: %v\n", err)
			}
			break
		}
		fmt.Print(resp)
		if strings.EqualFold(line, "QUIT") {
			break
		}
	}
}
