package journal

var benchOptions = []struct {
	name string
	opts Options
}{{"grow", Options{}}, {"prealloc", Options{Preallocate: true}}}
