import walle
from walle import Delete, Insert, Out, Read, Update
from walle_types.pg import OrdersChange


@walle.transform
def f(change: OrdersChange) -> list[Out]:
    match change:
        case Insert() | Read():
            note = change.after["note"]
            if note is not None:
                print("upper", note)
                return [
                    Out.of(
                        change,
                        after={"id": change.after["id"], "note": note.upper(), "size": len(note)},
                        route={"topic": "orders-upper"},
                        key="k-" + note,
                    ),
                    Out.of(change),
                ]
            return [Out.of(change)]
        case Update() | Delete():
            return [Out.of(change)]
