package engine

type Tick struct {
	Sym   uint32
	Price float64
	TS    int64 // feed timestamp as received (unix seconds or ms, feed-dependent)
	Recv  int64 // ingest time, unix nanos
}

type Kind uint8

const (
	Above Kind = iota + 1
	Below
)

func (k Kind) String() string {
	switch k {
	case Above:
		return "above"
	case Below:
		return "below"
	}
	return "unknown"
}

func ParseKind(s string) (Kind, bool) {
	switch s {
	case "above":
		return Above, true
	case "below":
		return Below, true
	}
	return 0, false
}

type Rule struct {
	ID    uint64
	User  uint32
	Sym   uint32
	Kind  Kind
	Level float64
}

type Alert struct {
	Rule  Rule
	Price float64
	TS    int64
	Recv  int64
	Fired int64
}

// Sink is called concurrently from shard goroutines.
type Sink func(a *Alert)
