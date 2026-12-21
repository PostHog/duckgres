package pgparse

import (
	"sync"

	pg_query "github.com/pganalyze/pg_query_go/v18"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

const (
	// maxDeparseDepth bounds message nesting. It equals the protobuf nesting
	// limit libpg_query applies when decoding a tree to deparse
	// (PG_QUERY_PROTOBUF_MAX_DEPTH), so nothing the deparser could accept is
	// refused here; deeper trees, which only transforms can build, are refused
	// before they are serialized at all.
	maxDeparseDepth = 10000

	// maxDeparseMessages bounds the total work of the walk, which equals the
	// size of the serialized tree. It is far above any real statement (a
	// 5,000-row INSERT is about 60,000 messages); it exists to stop a tree
	// that shares subtrees from expanding exponentially when serialized.
	maxDeparseMessages = 1 << 24
)

// deparseMessageLimit is maxDeparseMessages; tests lower it to exercise the
// bound quickly.
var deparseMessageLimit = maxDeparseMessages

// validateForDeparse walks tree once, iteratively (the walk itself must not
// recurse, since the depth it guards against is arbitrary), and rejects:
//
//   - nesting deeper than maxDeparseDepth or more than maxDeparseMessages
//     messages (ErrQueryTooComplex);
//   - a cycle, i.e. a message that is its own ancestor (ErrInvalidDeparse).
//     A subtree reachable from two places is fine; transforms reuse nodes;
//   - an empty value in a string field the deparser requires to be non-empty
//     (ErrInvalidDeparse; see checkRequiredValues).
func validateForDeparse(tree *pg_query.ParseResult) error {
	if tree == nil {
		return nil
	}
	w := walker{active: make(map[proto.Message]struct{})}
	if err := w.enter(tree.ProtoReflect()); err != nil {
		return err
	}
	for len(w.stack) > 0 {
		top := &w.stack[len(w.stack)-1]
		child, ok := top.next()
		if !ok {
			delete(w.active, top.key)
			w.stack = w.stack[:len(w.stack)-1]
			continue
		}
		if err := w.enter(child); err != nil {
			return err
		}
	}
	return nil
}

type walker struct {
	stack    []frame
	active   map[proto.Message]struct{} // messages on the current path
	messages int
}

func (w *walker) enter(m protoreflect.Message) error {
	w.messages++
	if w.messages > deparseMessageLimit || len(w.stack) >= maxDeparseDepth {
		return tooComplex(nil)
	}
	if !m.IsValid() {
		// A nil message (e.g. a nil list element) has no fields to walk.
		return nil
	}
	key := m.Interface()
	if _, onPath := w.active[key]; onPath {
		return invalidDeparse(detailCycle)
	}
	if err := checkRequiredValues(key); err != nil {
		return err
	}
	w.active[key] = struct{}{}
	w.stack = append(w.stack, frame{msg: m, plan: planFor(m.Descriptor()), key: key})
	return nil
}

// frame is a resumable iterator over one message's message-typed children.
type frame struct {
	msg  protoreflect.Message
	plan *messagePlan
	key  proto.Message

	field int               // next index into plan.fields
	list  protoreflect.List // repeated field being iterated, if any
	elem  int               // next index into list
	oneof int               // next index into plan.oneofs
}

func (f *frame) next() (protoreflect.Message, bool) {
	for {
		if f.list != nil {
			if f.elem < f.list.Len() {
				v := f.list.Get(f.elem)
				f.elem++
				return v.Message(), true
			}
			f.list = nil
		}
		if f.field < len(f.plan.fields) {
			fd := f.plan.fields[f.field]
			f.field++
			if !f.msg.Has(fd) {
				continue
			}
			if fd.IsList() {
				f.list = f.msg.Get(fd).List()
				f.elem = 0
				continue
			}
			return f.msg.Get(fd).Message(), true
		}
		if f.oneof < len(f.plan.oneofs) {
			od := f.plan.oneofs[f.oneof]
			f.oneof++
			// WhichOneof keeps the walk O(1) for Node, whose oneof has a field
			// per node type.
			fd := f.msg.WhichOneof(od)
			if fd == nil || !isMessageField(fd) {
				continue
			}
			if fd.IsList() {
				f.list = f.msg.Get(fd).List()
				f.elem = 0
				continue
			}
			return f.msg.Get(fd).Message(), true
		}
		return nil, false
	}
}

// messagePlan lists the fields of a message type that can hold messages.
type messagePlan struct {
	fields []protoreflect.FieldDescriptor // outside any oneof
	oneofs []protoreflect.OneofDescriptor // with at least one message field
}

var plans sync.Map // protoreflect.FullName -> *messagePlan

func planFor(md protoreflect.MessageDescriptor) *messagePlan {
	if p, ok := plans.Load(md.FullName()); ok {
		return p.(*messagePlan)
	}
	p := &messagePlan{}
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		// The parse tree schema has no map fields
		// (TestParseTreeSchemaHasNoMapFields), so maps need no walking.
		if fd.ContainingOneof() != nil || fd.IsMap() || !isMessageField(fd) {
			continue
		}
		p.fields = append(p.fields, fd)
	}
	oneofs := md.Oneofs()
	for i := 0; i < oneofs.Len(); i++ {
		od := oneofs.Get(i)
		ofs := od.Fields()
		for j := 0; j < ofs.Len(); j++ {
			if isMessageField(ofs.Get(j)) {
				p.oneofs = append(p.oneofs, od)
				break
			}
		}
	}
	actual, _ := plans.LoadOrStore(md.FullName(), p)
	return actual.(*messagePlan)
}

func isMessageField(fd protoreflect.FieldDescriptor) bool {
	return fd.Kind() == protoreflect.MessageKind || fd.Kind() == protoreflect.GroupKind
}

// Reasons a tree is refused before deparsing. They are fixed strings, so
// rejections never echo the statement.
const (
	detailCycle                  = "the statement tree contains a cycle"
	detailSubscriptionConnection = "ALTER SUBSCRIPTION ... CONNECTION requires a non-empty connection string"
	detailTransactionID          = "a prepared transaction requires a non-empty transaction identifier"
	detailLoadFilename           = "LOAD requires a non-empty file name"
	detailEnumValue              = "ALTER TYPE ... VALUE requires a non-empty enum label"
	detailConversionEncoding     = "CREATE CONVERSION requires non-empty encoding names"
)

var invalidDeparseDetails = []string{
	detailCycle,
	detailSubscriptionConnection,
	detailTransactionID,
	detailLoadFilename,
	detailEnumValue,
	detailConversionEncoding,
}

// checkRequiredValues rejects a message whose string field is empty where the
// deparser requires a non-empty value. Because proto3 omits empty string
// fields during serialization, these required string-literal fields must be
// validated before Deparse.
//
// The check runs when the walk enters each message, so it covers statements
// nested in other statements (BEGIN ATOMIC bodies, rules, EXPLAIN, ...).
// Fields that are legitimately unset are not checked: AlterEnumStmt.OldVal is
// empty for ADD VALUE, and the deparser guards its other optional fields.
func checkRequiredValues(m proto.Message) error {
	switch n := m.(type) {
	case *pg_query.AlterSubscriptionStmt:
		if n.Kind == pg_query.AlterSubscriptionType_ALTER_SUBSCRIPTION_CONNECTION && n.Conninfo == "" {
			return invalidDeparse(detailSubscriptionConnection)
		}
	case *pg_query.TransactionStmt:
		switch n.Kind {
		case pg_query.TransactionStmtKind_TRANS_STMT_PREPARE,
			pg_query.TransactionStmtKind_TRANS_STMT_COMMIT_PREPARED,
			pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK_PREPARED:
			if n.Gid == "" {
				return invalidDeparse(detailTransactionID)
			}
		}
	case *pg_query.LoadStmt:
		if n.Filename == "" {
			return invalidDeparse(detailLoadFilename)
		}
	case *pg_query.AlterEnumStmt:
		if n.NewVal == "" {
			return invalidDeparse(detailEnumValue)
		}
	case *pg_query.CreateConversionStmt:
		if n.ForEncodingName == "" || n.ToEncodingName == "" {
			return invalidDeparse(detailConversionEncoding)
		}
	}
	return nil
}
