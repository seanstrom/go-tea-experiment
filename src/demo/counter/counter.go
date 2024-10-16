package counter

import . "demo/platform"

type CounterState struct {
	Count int
}

type CounterMessageTag int

const (
	Increment CounterMessageTag = iota
	Decrement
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
	return model, nil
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

func Subs(model CounterModel) Sub[CounterMsg] {
	return nil
}
