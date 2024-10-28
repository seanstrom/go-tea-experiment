package platform

import "context"

type Model_[State any] struct {
	State State
}

type Msg_[Message any] struct {
	Message Message
}

type Program[Msg any, Model any] struct {
	Init   func(flags any) (Model, Cmd[Msg])
	Update func(Msg, Model) (Model, Cmd[Msg])
	Subs   func(Model) []Sub[Msg]
}

type Cmd[Msg any] func(context.Context) []Msg

type Sub[Msg any] func(context.Context) []Msg

func NewMsg[Message any](message Message) Msg_[Message] {
	return Msg_[Message]{Message: message}
}

func NewProgram[
	// Type Params
	Event any,
	State any,
	Msg Msg_[Event],
	Model Model_[State],
	Init func(flags any) (Model, Cmd[Msg]),
	Update func(Msg, Model) (Model, Cmd[Msg]),
	Subs func(Model) []Sub[Msg]](
	// Func Args
	init Init,
	update Update,
	subs Subs) Program[Msg, Model] {
	return Program[Msg, Model]{
		Init:   init,
		Update: update,
		Subs:   subs,
	}
}
