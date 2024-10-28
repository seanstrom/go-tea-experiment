package main

import (
	"context"
	"demo/counter"
	. "demo/platform"
	"fmt"
	"sync"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/sourcegraph/conc/pool"
)

type Actor[Msg any, Model any] interface {
	Send(msg Msg)
}

type Reaction[Msg any, Model any] struct {
	Model Model
	Cmds  Cmd[Msg]
}

type ReactorQueue struct {
	count     int
	waitGroup *sync.WaitGroup
}

func (queue *ReactorQueue) Add(amount int) {
	queue.count += amount
	queue.waitGroup.Add(amount)
}

func (queue *ReactorQueue) Done() {
	queue.count -= 1
	queue.waitGroup.Done()
}

func (queue *ReactorQueue) Clear() {
	for range queue.count {
		queue.Done()
	}
}

func (queue *ReactorQueue) Wait() {
	queue.waitGroup.Wait()
}

type Reactor[Msg any, Model any] struct {
	model    Model
	inbox    chan Msg
	outbox   chan Reaction[Msg, Model]
	program  Program[Msg, Model]
	queue    *ReactorQueue
	handlers *conc.WaitGroup
	running  bool
	ctx      context.Context
	cancel   context.CancelFunc
}

func (reactor *Reactor[Msg, Model]) Send(msg Msg) {
	if reactor.running {
		reactor.queue.Add(1)
		reactor.inbox <- msg
	}
}

func (reactor *Reactor[Msg, Model]) React(effector Effector[Msg, Model]) {
	for {
		select {
		case <-reactor.ctx.Done():
		case reaction := <-reactor.outbox:
			fmt.Println("reaction")
			fmt.Printf("model: %+v\n", reaction.Model)
			subs := reactor.program.Subs(reaction.Model)
			reactor.handlers.Go(func() {
				effector(reactor.ctx, reactor, reaction.Model, reaction.Cmds, subs)
				select {
				case <-reactor.ctx.Done():
				default:
					reactor.queue.Done()
				}
			})
		}
	}
}

func (reactor *Reactor[Msg, Model]) Cancel() {
	reactor.cancel()
	reactor.queue.Clear()
	reactor.running = false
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
	ctx context.Context,
	actor Actor[Msg, Model],
	model Model,
	cmd Cmd[Msg],
	subs []Sub[Msg])

func NewEffector[Msg any, Model any]() Effector[Msg, Model] {
	var effector Effector[Msg, Model] = func(ctx context.Context, actor Actor[Msg, Model], model Model, cmd Cmd[Msg], subs []Sub[Msg]) {
		tasks := pool.New().WithContext(ctx)
		defer tasks.Wait()

		if subs != nil {
			for _, sub := range subs {
				tasks.Go(func(ctx context.Context) error {
					finished := make(chan any)
					go func() {
						msgs := sub(ctx)
						for _, msg := range msgs {
							actor.Send(msg)
						}
						finished <- nil
					}()

					select {
					case <-ctx.Done():
					case <-finished:
					}
					return nil
				})
			}
		}

		if cmd != nil {
			tasks.Go(func(ctx context.Context) error {
				msgs := cmd(ctx)
				for _, msg := range msgs {
					actor.Send(msg)
				}
				return nil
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
		for {
			select {
			case <-reactor.ctx.Done():
			case msg := <-reactor.inbox:
				fmt.Printf("%+v\n", msg)
				reactor.Update(msg)
			}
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
	var waitGroup sync.WaitGroup
	handlers := conc.NewWaitGroup()
	queue := ReactorQueue{count: 0, waitGroup: &waitGroup}
	ctx, cancel := context.WithCancel(context.Background())
	reactor := Reactor[Msg, Model]{
		ctx:      ctx,
		cancel:   cancel,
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

	ready := counterReactor.Start()
	defer counterReactor.Stop()

	select {
	case <-ready:
		msg := NewMsg(counter.CounterIncrement())
		counterReactor.Send(msg)
		time.Sleep(time.Second)
		counterReactor.Cancel()
	}
}

func main() {
	demoCounter()
}
