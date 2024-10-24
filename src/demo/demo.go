package main

import (
	"demo/counter"
	. "demo/platform"
	"fmt"
	"sync"

	"github.com/sourcegraph/conc"
)

type Actor[Msg any, Model any] interface {
	Send(msg Msg)
}

type Reaction[Msg any, Model any] struct {
	Model Model
	Cmds  Cmd[Msg]
}

type Reactor[Msg any, Model any] struct {
	model    Model
	inbox    chan Msg
	outbox   chan Reaction[Msg, Model]
	program  Program[Msg, Model]
	queue    *sync.WaitGroup
	handlers *conc.WaitGroup
	running  bool
}

func (reactor *Reactor[Msg, Model]) Send(msg Msg) {
	if reactor.running {
		reactor.queue.Add(1)
		reactor.inbox <- msg
	}
}

func (reactor *Reactor[Msg, Model]) React(effector Effector[Msg, Model]) {
	for reaction := range reactor.outbox {
		fmt.Println("reaction")
		fmt.Printf("model: %+v\n", reaction.Model)
		subs := reactor.program.Subs(reaction.Model)
		reactor.handlers.Go(func() {
			effector(reactor, reaction.Model, reaction.Cmds, subs)
			reactor.queue.Done()
		})
	}
}

func (reactor *Reactor[Msg, Model]) Update(msg Msg) {
	model, cmds := reactor.program.Update(msg, reactor.model)
	reactor.model = model
	reactor.outbox <- Reaction[Msg, Model]{
		Model: model,
		Cmds:  cmds,
	}
}

func (reactor *Reactor[Msg, Model]) Init() {
	model, cmds := reactor.program.Init(nil)
	reactor.running = true
	reactor.model = model
	reactor.queue.Add(1)
	reactor.outbox <- Reaction[Msg, Model]{
		Model: model,
		Cmds:  cmds,
	}
}

type Effector[Msg any, Model any] func(
	actor Actor[Msg, Model],
	model Model,
	cmd Cmd[Msg],
	subs []Sub[Msg])

func NewEffector[Msg any, Model any]() Effector[Msg, Model] {
	var effector Effector[Msg, Model] = func(actor Actor[Msg, Model], model Model, cmd Cmd[Msg], subs []Sub[Msg]) {
		tasks := conc.NewWaitGroup()
		defer tasks.Wait()

		if subs != nil {
			for _, sub := range subs {
				tasks.Go(func() {
					msg := sub()
					actor.Send(msg)
				})
			}
		}

		if cmd != nil {
			tasks.Go(func() {
				msgs := cmd()
				for _, msg := range msgs {
					actor.Send(msg)
				}
			})
		}
	}
	return effector
}

func (reactor *Reactor[Msg, Model]) Start() chan interface{} {
	var boot sync.WaitGroup
	boot.Add(2)
	ready := make(chan interface{})
	reactor.Init()
	go func() {
		boot.Done()
		for msg := range reactor.inbox {
			reactor.Update(msg)
		}
	}()
	go func() {
		boot.Done()
		reactor.React(NewEffector[Msg, Model]())
	}()
	go func() {
		boot.Wait()
		ready <- nil
	}()
	return ready
}

func (reactor *Reactor[Msg, Model]) Stop() {
	reactor.queue.Wait()
	reactor.handlers.Wait()
	reactor.running = false
	close(reactor.inbox)
	close(reactor.outbox)
}

func NewReactor[Msg any, Model any](program Program[Msg, Model]) Reactor[Msg, Model] {
	var queue sync.WaitGroup
	handlers := conc.NewWaitGroup()
	reactor := Reactor[Msg, Model]{
		program:  program,
		queue:    &queue,
		handlers: handlers,
		inbox:    make(chan Msg, 1),
		outbox:   make(chan Reaction[Msg, Model], 1),
	}
	return reactor
}

func demoCounter() {
	program := NewProgram(counter.Init, counter.Update, counter.Subs)
	counterReactor := NewReactor(program)
	defer counterReactor.Stop()
	ready := counterReactor.Start()
	select {
	case <-ready:
		msg := NewMsg(counter.CounterIncrement())
		counterReactor.Send(msg)
	}
}

func main() {
	demoCounter()
}
