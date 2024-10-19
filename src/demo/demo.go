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
}

func (reactor *Reactor[Msg, Model]) Send(msg Msg) {
	reactor.queue.Add(1)
	reactor.inbox <- msg
}

func (reactor *Reactor[Msg, Model]) React(handler func(reactor Actor[Msg, Model], model Model, cmds Cmd[Msg], subs []Sub[Msg])) {
	for reaction := range reactor.outbox {
		fmt.Println("reaction")
		fmt.Printf("model: %+v\n", reaction.Model)
		subs := reactor.program.Subs(reaction.Model)
		reactor.handlers.Go(func() {
			handler(reactor, reaction.Model, reaction.Cmds, subs)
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
	reactor.model = model
	reactor.outbox <- Reaction[Msg, Model]{
		Model: model,
		Cmds:  cmds,
	}
}

func (reactor *Reactor[Msg, Model]) Start() {
	reactor.Init()
	for msg := range reactor.inbox {
		reactor.Update(msg)
	}

}

func (reactor *Reactor[Msg, Model]) Stop() {
	reactor.queue.Wait()
	reactor.handlers.Wait()
	close(reactor.inbox)
	close(reactor.outbox)
}

func NewReactor[Msg any, Model any](program Program[Msg, Model]) Reactor[Msg, Model] {
	var queue sync.WaitGroup
	queue.Add(1)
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

func handleEffects(
	actor Actor[counter.CounterMsg, counter.CounterModel],
	model counter.CounterModel,
	cmd Cmd[counter.CounterMsg],
	subs []Sub[counter.CounterMsg]) {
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

func demoCounter() {
	program := NewProgram(counter.Init, counter.Update, counter.Subs)
	counterReactor := NewReactor(program)
	defer counterReactor.Stop()

	go func() {
		counterReactor.Start()
	}()

	go func() {
		counterReactor.React(handleEffects)
	}()

	go func() {
		msg := NewMsg(counter.CounterIncrement())
		counterReactor.Send(msg)
	}()
}

func main() {
	demoCounter()
}
