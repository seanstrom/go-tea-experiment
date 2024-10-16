package platform

type Model_[State any] struct {
	State State
}

type Msg_[Message any] struct {
	Message Message
}

type Program[Init any, Update any, Subs any] struct {
	Init   Init
	Update Update
	Subs   Subs
}

type Cmd[Msg any] func()
type Sub[Msg any] func()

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
	Subs func(Model) Sub[Msg]](
	// Func Args
	init Init,
	update Update,
	subs Subs) Program[Init, Update, Subs] {
	return Program[Init, Update, Subs]{
		Init:   init,
		Update: update,
		Subs:   subs,
	}
}
