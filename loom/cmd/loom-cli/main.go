// Command loom-cli operates through a private, target-bound P0 operator socket.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/ningzio/agent-todo/loom/internal/transport/operator"
)

func main() {
	path := flag.String("socket", "", "authorized local operator socket")
	approval := flag.String("approval", "", "reference to a host-approved action")
	flag.Usage = func() {
		fmt.Fprintln(os.Stderr, "loom-cli -socket PATH [-approval REF] status|candidates|unblock|rework|cancel|revoke|reconcile")
	}
	flag.Parse()
	if *path == "" || flag.NArg() != 1 {
		flag.Usage()
		os.Exit(2)
	}
	reply, e := operator.Call(*path, operator.Command{Action: flag.Arg(0), Approval: *approval})
	if e != nil {
		fmt.Fprintln(os.Stderr, "operator unavailable")
		os.Exit(1)
	}
	fmt.Println(reply.Message)
	if !reply.OK {
		os.Exit(1)
	}
}
