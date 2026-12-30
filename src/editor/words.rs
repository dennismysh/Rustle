//! The words of the language, and what to say about them.

/// A word, what to write after it (`$0` is where the cursor goes), and what it does.
pub struct Word {
    pub name: &'static str,
    pub rest: &'static str,
    pub about: &'static str,
}

const fn word(name: &'static str, rest: &'static str, about: &'static str) -> Word {
    Word { name, rest, about }
}

/// What a stage can follow.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Needs {
    /// A set or a list.
    Rows,
    /// A set or a list of records.
    Records,
    /// A set, not a list.
    Set,
    SetOfRecords,
    /// A set of whole rows of a table.
    Stored,
    /// Something sorted.
    List,
    /// Rows that can be told apart, so that none counts twice.
    Keyed,
    KeyedList,
}

pub const STAGES: [(Needs, Word); 26] = {
    use Needs::*;
    [
        (Rows, word("where", " $0", "`where condition` keeps the rows that pass.")),
        (Records, word("select", " { $0 }", "`select { id, total: … }` makes records with only these fields.")),
        (Records, word("with", " $0", "`with total = …` adds a field to each row.")),
        (
            SetOfRecords,
            word(
                "group",
                " $0",
                "`group status`, or `group month(placed) as m`, gives one record per value: the key, and `rows`, the set \
                 of its rows.",
            ),
        ),
        (Rows, word("sort", " $0", "`sort a desc, b` makes a list in this order.")),
        (List, word("take", " $0", "`take 5` keeps the first rows of a list.")),
        (List, word("skip", " $0", "`skip 20 | take 10` leaves out the first rows of a list, as for the third page.")),
        (List, word("number", " as $0", "`number as n` adds each row's place in the list, from 1.")),
        (
            List,
            word(
                "rank",
                " as $0",
                "`rank as place` adds the place, which rows that sort alike share, as in 1, 2, 2, 4.",
            ),
        ),
        (List, word("first", "", "`first` gives the first row of a list as an option.")),
        (Rows, word("distinct", "", "`distinct` keeps each value once, and makes a list a set again.")),
        (
            SetOfRecords,
            word(
                "flatten",
                " $0",
                "`flatten items as i` gives one row per item, with the item in `i`. Rows without any are dropped.",
            ),
        ),
        (Rows, word("count", "", "`count` is how many rows there are.")),
        (Keyed, word("sum", "($0)", "`sum(x)` adds up. The sum of nothing is 0.")),
        (Keyed, word("avg", "($0)", "`avg(x)` is the average, `none` if there are no rows.")),
        (Rows, word("min", "($0)", "`min(x)` is the smallest value, `none` if there are no rows.")),
        (Rows, word("max", "($0)", "`max(x)` is the largest value, `none` if there are no rows.")),
        (Rows, word("any", "($0)", "`any(condition)` says whether it holds for a row.")),
        (Rows, word("all", "($0)", "`all(condition)` says whether it holds for every row.")),
        (Rows, word("empty", "", "`empty` says whether there are no rows.")),
        (Set, word("union", " $0", "`a | union b` has the rows that are in either set.")),
        (Set, word("minus", " $0", "`a | minus b` has the rows of `a` that aren't in `b`.")),
        (Set, word("intersect", " $0", "`a | intersect b` has the rows that are in both sets.")),
        (KeyedList, word("scan", " $0", "`scan total = 0 then total + x` adds a running total over a sorted list.")),
        (List, word("lag", " as $0", "`lag as prev` adds the row before this one, as an option.")),
        (
            Stored,
            word(
                "expand",
                " $0",
                "`expand reports as depth to 5` gives the rows, the rows they lead to, and so on. It ends even on a \
                 cycle.",
            ),
        ),
    ]
};

/// Functions, each with the type of its first value if it can be written after that, as in `name.lower()`.
pub const FUNCTIONS: [(&str, Word); 20] = [
    ("", word("divide", "($0)", "`divide(a, b, 2)` is `a / b` with this many digits, `none` if `b` is 0.")),
    ("", word("repeated", "($0)", "`sum(repeated(x))` allows a total that counts a value more than once.")),
    ("Date", word("month", "($0)", "`month(date)` is the first day of its month. It takes an Instant too.")),
    ("Date", word("year", "($0)", "`year(date)` is the first day of its year. It takes an Instant too.")),
    (
        "Instant",
        word("date", "($0)", "`date(instant)` is its day in UTC. `date(text)` reads a day, `none` if it isn't one."),
    ),
    ("Text", word("instant", "($0)", "`instant(text)` reads a moment, `none` if it isn't one.")),
    ("Text", word("int", "($0)", "`int(text)` reads a whole number, `none` if it isn't one.")),
    (
        "Text",
        word("decimal", "($0)", "`decimal(text, 2)` reads a number with this many digits, `none` if it isn't one."),
    ),
    ("Int", word("text", "($0)", "`text(number)` writes a whole number or a date as a text.")),
    ("Text", word("length", "($0)", "`length(text)` is how many characters it has.")),
    ("Text", word("substring", "($0)", "`substring(text, 1, 3)` has the first three characters.")),
    (
        "Text",
        word(
            "like",
            "($0)",
            "`like(text, \"a%b\")` says whether it has this form. `%` stands for any text and `_` for one character.",
        ),
    ),
    ("Text", word("lower", "($0)", "`lower(text)` has small letters only.")),
    ("Text", word("upper", "($0)", "`upper(text)` has capital letters only.")),
    ("Text", word("trim", "($0)", "`trim(text)` has no spaces around it.")),
    ("Text", word("contains", "($0)", "`contains(text, part)` says whether the part stands in the text.")),
    ("Text", word("starts_with", "($0)", "`starts_with(text, part)` says whether the text starts with the part.")),
    ("Text", word("ends_with", "($0)", "`ends_with(text, part)` says whether the text ends with the part.")),
    ("Text", word("mentions", "($0)", "`mentions(text, words)` counts how many of the words stand in the text.")),
    (
        "Vector",
        word("near", "($0)", "`near(a, b)` is how far apart two vectors are: 0 for the same meaning, at most 2."),
    ),
];

/// What can be read from `Json`.
pub const JSON: [Word; 11] = [
    word("text", "()", "`.text()` reads a text, `none` if this isn't one."),
    word("int", "()", "`.int()` reads a whole number, `none` if this isn't one."),
    word("decimal", "($0)", "`.decimal(2)` reads a number with this many digits, `none` if it doesn't fit."),
    word("bool", "()", "`.bool()` reads true or false, `none` if this is neither."),
    word("date", "()", "`.date()` reads a date, `none` if this isn't one."),
    word("instant", "()", "`.instant()` reads an instant, `none` if this isn't one."),
    word("kind", "()", "`.kind()` is `\"object\"`, `\"list\"`, `\"text\"`, `\"number\"`, `\"bool\"` or `\"none\"`."),
    word("items", "()", "`.items()` turns a list into rows `{ at, value }`, counting from 0."),
    word("entries", "()", "`.entries()` turns an object into rows `{ name, value }`."),
    word("get", "(\"$0\")", "`.get(\"first name\")` goes to a field with an odd name."),
    word("at", "($0)", "`.at(0)` goes to a place in a list, counting from 0."),
];

/// Words that begin a value.
pub const VALUES: [Word; 7] = [
    word("if", " $0", "`if a then b else c` is `b` where `a` holds, and `c` elsewhere."),
    word("match", " $0", "`match status { Paid => 1, Placed, Shipped => 0 }` has an arm for every case."),
    word("some", "($0)", "`some(x)` is a value that is there, where it could be missing."),
    word("none", "", "`none` is a value that is missing."),
    word("true", "", ""),
    word("false", "", ""),
    word("every", " $0", "`every 1.month from a to b` gives a row `{ start, next }` for each step in time."),
];

/// All other words.
pub const OTHERS: [Word; 32] = [
    word("table", " $0", "`table orders { key id: Id  … }` says which fields the rows of a table have."),
    word("enum", " $0", "`enum Status { Placed, Paid }` is a type with these cases."),
    word("type", " $0", "`type Money = Decimal` names a kind of value, which then doesn't mix with others."),
    word("param", " $0", "`param min: Decimal = 0` is a value that is given when the query runs."),
    word("let", " $0", "`let big = orders | where total > 100` gives a value a name."),
    word("fn", " $0", "`fn total(o: orders) = …` gives a calculation a name."),
    word("metric", " $0", "`metric revenue \"what it means\" = orders | …` is a number with one agreed definition."),
    word("test", " \"$0\"", "`test \"name\" { given orders = [ … ]  expect [ … ] }` checks the query on a few rows."),
    word("given", " $0", "`given orders = [ { id: 1 } ]` gives a table or a parameter for a test."),
    word("expect", " $0", "`expect [ … ]` is what the query has to give in this test."),
    word("asking", " $0", "`asking user { region: Text }` says what is known about whoever runs a query."),
    word("ask", " $0", "`ask moods \"question\" = reviews | select { … }` is what `rustle ask` asks a model."),
    word("visible", "", "`orders visible where …` says which rows anyone gets to see."),
    word("key", " $0", "The key tells the rows of a table apart."),
    word("many", " $0", "`many orders via customer` is the rows of `orders` whose `customer` is this one."),
    word("via", " $0", "`many orders via customer` is the rows of `orders` whose `customer` is this one."),
    word("loose", " $0", "`loose customers` is a reference to a row that may not be there."),
    word("from", " $0", ""),
    word("as", " $0", "`as` gives a name to what comes before it."),
    word("then", " $0", ""),
    word("else", " $0", ""),
    word("to", " $0", ""),
    word("in", " $0", "`x in set` says whether the set has this value."),
    word("is", " $0", "`x is some` and `x is none` ask whether a value is there."),
    word("desc", "", "`sort x desc` starts with the largest."),
    word("this", "", "`this` is the current row."),
    word("db", "", "`db.orders` is the table, where a field is also called `orders`."),
    word("end", " $0", "`end NAME` closes an indented block."),
    word("days", "", "`7.days` is a length of time."),
    word("hours", "", "`2.hours` is a length of time."),
    word("minutes", "", "`30.minutes` is a length of time."),
    word("rows", "", ""),
];

pub const TYPES: [Word; 10] = [
    word("Id", "", "The row's own name, a number or a text. Other tables refer to it by the name of its table."),
    word("Int", "", "A whole number."),
    word("Decimal", "", "A number with an exact fraction."),
    word("Text", "", "Text."),
    word("Bool", "", "`true` or `false`."),
    word("Date", "", "A day, such as `@2026-01-31`."),
    word("Instant", "", "A moment, such as `@2026-01-31T09:30:00Z`."),
    word("Json", "", "Anything. Read a type from it first, as in `data.age.int()`."),
    word("Vector", "", "Numbers from an embedding model, to search by meaning with `near`."),
    word("Auto", "", "`key row: Auto` numbers the rows of a table that has no key."),
];

/// What a word does, wherever it stands.
pub fn about(name: &str) -> Option<&'static str> {
    let all = VALUES.iter().chain(&OTHERS).chain(&TYPES);
    all.chain(FUNCTIONS.iter().map(|f| &f.1)).find(|w| w.name == name && !w.about.is_empty()).map(|w| w.about)
}
