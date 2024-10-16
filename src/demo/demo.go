package main

import "fmt"
import "demo/counter"
import "demo/platform"

func main() {
	program := platform.NewProgram(counter.Init, counter.Update, counter.Subs)
	model, _ := program.Init(nil)
	msg := platform.NewMsg(counter.CounterIncrement())
	updated, _ := program.Update(msg, model)
	updated, _ = program.Update(msg, updated)

	fmt.Printf("state: count: %v", updated.State.Count)
}
