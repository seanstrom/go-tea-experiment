package counter

import (
	"context"
	"demo/platform"
	. "demo/platform"
	"time"
)

type CounterState struct {
	Count int
}

type CounterMessageTag string

const (
	Increment CounterMessageTag = "increment"
	Decrement CounterMessageTag = "decrement"
)

type CounterMessage struct {
	Tag CounterMessageTag
}

func CounterIncrement() CounterMessage {
	return CounterMessage{Tag: Increment}
}

type CounterModel = Model_[CounterState]
type CounterMsg = Msg_[CounterMessage]

func Init(flags any) (CounterModel, Cmd[CounterMsg]) {
	model := CounterModel{
		State: CounterState{Count: 0},
	}
	return model, func(ctx context.Context) []CounterMsg {
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(time.Second):
			return []CounterMsg{platform.NewMsg(CounterIncrement())}
		}
	}
}

func Update(msg CounterMsg, model CounterModel) (CounterModel, Cmd[CounterMsg]) {
	switch msg.Message.Tag {
	case Increment:
		model.State.Count += 1
	case Decrement:
		model.State.Count -= 1
	}
	return model, nil
}

func Subs(model CounterModel) []Sub[CounterMsg] {
	if model.State.Count == 2 {
		return []Sub[CounterMsg]{
			func(ctx context.Context) []CounterMsg {
				time.Sleep(time.Second * 5)
				return []CounterMsg{platform.NewMsg(CounterIncrement())}
			},
		}
	}

	return nil
}
