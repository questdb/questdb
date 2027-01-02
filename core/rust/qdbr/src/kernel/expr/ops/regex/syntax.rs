/*+*****************************************************************************
 *     ___                  _   ____  ____
 *    / _ \ _   _  ___  ___| |_|  _ \| __ )
 *   | | | | | | |/ _ \/ __| __| | | |  _ \
 *   | |_| | |_| |  __/\__ \ |_| |_| | |_) |
 *    \__\_\\__,_|\___||___/\__|____/|____/
 *
 *  Copyright (c) 2014-2019 Appsicle
 *  Copyright (c) 2019-2026 QuestDB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 *
 ******************************************************************************/

//! The syntax of `java.util.regex.Pattern`: reads a pattern into a [`Tree`].
//!
//! A pattern means here what it means to Java, down to the constructs that
//! Java reads in a way nobody would guess, such as a character that a class
//! adds after an intersection. A pattern that Java rejects fails with the same
//! description at the same index, which counts code points and, after a quote,
//! those of the pattern without its quotes.
//!
//! The parser keeps the open groups and classes on a stack of its own, so that
//! no pattern nests too deep.

use crate::kernel::expr::ops::regex::set::{is_in, Set};
use crate::kernel::expr::ops::regex::unicode::{self, Named};
use std::collections::HashMap;

pub type NodeId = u32;

/// The repetitions of a quantifier without an upper bound.
pub const UNBOUNDED: u32 = i32::MAX as u32;

/// How a reference to a group compares characters.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Fold {
    None,
    Ascii,
    Unicode,
}

/// What matches no character.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Assert {
    /// `^`
    Start,
    /// `\z`
    End,
    /// `^` of each line.
    LineStart { is_unix: bool },
    /// `$` and `\Z`.
    LineEnd { is_unix: bool, is_multiline: bool },
    /// `\G`
    Resume,
    /// `\b` and `\B`.
    Boundary { is_negated: bool, is_unicode: bool },
    /// `\b{g}`
    GraphemeBoundary,
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Mode {
    Greedy,
    Lazy,
    Possessive,
}

/// How the iterations of a [`Repeat`] match.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum How {
    /// Each matches what its body matches first.
    Atom,
    /// As [`How::Atom`], of a group whose body matches in one way: the group
    /// captures the last iteration, when it has a number.
    Group(Option<u32>),
    /// Each matches in every way its body does. An iteration that matches no
    /// character is the last. With `has_memo`, no iteration starts twice where
    /// one failed.
    Loop { has_memo: bool },
}

#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Repeat {
    pub body: NodeId,
    pub min: u32,
    pub max: u32,
    pub mode: Mode,
    pub how: How,
    /// Whether the quantifier has no upper bound, rather than the largest.
    pub is_open: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Node {
    Empty,
    /// One code point.
    Char(u32),
    /// A code point of a set of [`Tree::sets`].
    Set(u32),
    Assert(Assert),
    /// `\R`
    LineBreak,
    /// `\X`
    Grapheme,
    Reference {
        group: u32,
        fold: Fold,
    },
    Sequence(Vec<NodeId>),
    /// The alternatives, the preferred one first.
    Choice(Vec<NodeId>),
    /// A group with a number.
    Group {
        index: u32,
        body: NodeId,
    },
    Ahead {
        body: NodeId,
        is_negated: bool,
    },
    /// Looks behind, over `min` to `max` characters: code points when the
    /// pattern after the parenthesis has one of two units, units when it has
    /// none.
    Behind {
        body: NodeId,
        is_negated: bool,
        min: i32,
        max: i32,
        in_code_points: bool,
    },
    /// `(?>X)`
    Atomic(NodeId),
    Repeat(Repeat),
}

/// What the parser knows of a node.
#[derive(Copy, Clone, Debug)]
pub struct Facts {
    /// Whether Java knows that the node matches a text in one way at most.
    pub is_deterministic: bool,
    /// Whether the node may match no character at all.
    pub is_nullable: bool,
}

/// A pattern. Every node follows its children, and all but the root have one
/// parent.
#[derive(Debug, Default)]
pub struct Tree {
    pub nodes: Vec<Node>,
    pub facts: Vec<Facts>,
    pub root: NodeId,
    /// The sets of the nodes: ranges in order.
    pub sets: Vec<Vec<(u32, u32)>>,
    /// The groups with a number, without group 0.
    pub group_count: u32,
    pub names: Vec<(String, u32)>,
    pub has_reference: bool,
    /// Whether a match can start only where a character does. Java looks for a
    /// match at each unit, the second of a pair among them, unless a character
    /// of the pattern, or a class it cannot tell to be of the basic plane, may
    /// have two.
    pub starts_at_chars: bool,
}

impl Tree {
    /// Whether Java matches the repetition as a `CharPropertyGreedy`: one step
    /// that takes every character it can.
    pub fn is_run(&self, repeat: &Repeat) -> bool {
        repeat.is_open
            && repeat.mode == Mode::Greedy
            && repeat.how == How::Atom
            && matches!(
                self.nodes[repeat.body as usize],
                Node::Char(_) | Node::Set(_)
            )
    }
}

/// The `PatternSyntaxException` of a pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SyntaxError {
    pub description: String,
    pub index: i64,
}

/// Why a pattern has no tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParseError {
    Syntax(SyntaxError),
    /// It names a character that [`Names`] lacks.
    Name(Vec<u32>),
}

/// The characters with the names that patterns use, as
/// `Character.codePointOf` finds them, `None` for a name of none. The names are
/// a table of the JVM, so Java adds those a pattern asks for.
pub type Names = HashMap<Vec<u32>, Option<u32>>;

type Parsed<T> = Result<T, ParseError>;

mod flag {
    pub const UNIX_LINES: u32 = 1;
    pub const IGNORE_CASE: u32 = 1 << 1;
    pub const COMMENTS: u32 = 1 << 2;
    pub const MULTILINE: u32 = 1 << 3;
    pub const DOT_ALL: u32 = 1 << 4;
    pub const UNICODE_CASE: u32 = 1 << 5;
    pub const CANONICAL: u32 = 1 << 6;
    pub const UNICODE_CLASSES: u32 = 1 << 7;
}

const fn code(c: char) -> u32 {
    c as u32
}

fn is_letter(ch: u32) -> bool {
    char::from_u32(ch).is_some_and(|c| c.is_ascii_alphabetic())
}

fn is_digit(ch: u32) -> bool {
    char::from_u32(ch).is_some_and(|c| c.is_ascii_digit())
}

fn hex(ch: u32) -> Option<u32> {
    char::from_u32(ch)?.to_digit(16)
}

fn octal(ch: u32) -> Option<u32> {
    char::from_u32(ch)?.to_digit(8)
}

/// `Pattern.isSupplementary`: whether Java stores the character as one that
/// may take two units.
fn is_wide(ch: u32) -> bool {
    ch >= 0x1_0000 || (0xD800..0xE000).contains(&ch)
}

/// The text of `code_points`, with U+FFFD for a surrogate.
fn text(code_points: &[u32]) -> String {
    let c = |&code| char::from_u32(code).unwrap_or(char::REPLACEMENT_CHARACTER);
    code_points.iter().map(c).collect()
}

/// What a group is for.
#[derive(Copy, Clone, PartialEq, Eq)]
enum Kind {
    /// The whole pattern.
    Pattern,
    Plain,
    Numbered(u32),
    Ahead {
        is_negated: bool,
    },
    /// The index of the character after the parenthesis.
    Behind {
        is_negated: bool,
        start: usize,
    },
    Atomic,
}

/// An open group.
struct Open {
    kind: Kind,
    /// The flags to restore at its end.
    flags: u32,
    /// The number of [`Parser::loops`] at its start.
    loops: usize,
    choice: Vec<NodeId>,
    sequence: Vec<NodeId>,
}

impl Open {
    fn new(kind: Kind, flags: u32, loops: usize) -> Self {
        Self {
            kind,
            flags,
            loops,
            choice: Vec::new(),
            sequence: Vec::new(),
        }
    }
}

/// `*`, `+`, `?` or `{n,m}` and what follows it.
struct Quantifier {
    min: u32,
    max: u32,
    mode: Mode,
    is_open: bool,
}

/// What an escape stands for.
enum Escape {
    Char(u32),
    Class(Named),
    Node(Node),
    /// No character. The caller asked for nothing else.
    Other,
}

/// How an operand joins those before it in a class.
#[derive(Copy, Clone)]
enum Join {
    Union,
    Intersection,
}

/// An operand of a class.
#[derive(Copy, Clone)]
enum Operand {
    /// The characters below 256 that the class lists one by one. Java keeps
    /// them in one table, so an operand has those that follow it too.
    Listed,
    /// One of [`OpenClass::operands`].
    Set(usize),
}

/// An open class.
struct OpenClass {
    /// Whether its bracket is its own, rather than that of the class whose
    /// intersection it is an operand of.
    has_bracket: bool,
    is_negated: bool,
    operands: Vec<Named>,
    joins: Vec<(Join, Operand)>,
    /// The operand before the current position, unless it was a listed
    /// character.
    last: Option<Operand>,
    listed: Set,
    /// Whether a character was listed since [`Operand::Listed`] joined.
    has_listed: bool,
    /// Whether the class reads the right side of an intersection.
    is_intersecting: bool,
    right: Option<Named>,
}

impl OpenClass {
    fn push(&mut self, named: Named) -> Operand {
        self.operands.push(named);
        Operand::Set(self.operands.len() - 1)
    }

    fn unite(&mut self, named: Named) {
        let operand = self.push(named);
        self.joins.push((Join::Union, operand));
        self.last = Some(operand);
    }

    fn finish(mut self) -> Named {
        if self.has_listed {
            self.joins.push((Join::Union, Operand::Listed));
        }
        let mut class: Option<Named> = None;
        for (join, operand) in self.joins {
            let (set, is_basic) = match operand {
                Operand::Listed => (&self.listed, true),
                Operand::Set(index) => {
                    let named = &self.operands[index];
                    (&named.set, named.is_basic)
                }
            };
            class = Some(match (class, join) {
                (None, _) => Named { set: set.clone(), is_basic },
                (Some(class), Join::Union) => Named {
                    set: class.set.union(set),
                    is_basic: class.is_basic && is_basic,
                },
                (Some(class), Join::Intersection) => Named {
                    set: class.set.intersect(set.clone()),
                    is_basic: class.is_basic && is_basic,
                },
            });
        }
        let class = class.unwrap_or_else(|| Named::basic(&[]));
        if self.is_negated {
            class.negate()
        } else {
            class
        }
    }
}

pub fn parse(pattern: &[u32], names: &Names) -> Parsed<Tree> {
    let mut parser = Parser::new(pattern, names);
    let root = parser.pattern()?;
    let has_memo = !parser.tree.has_reference;
    for &id in &parser.loops {
        if let Some(Node::Repeat(repeat)) = parser.tree.nodes.get_mut(id as usize) {
            repeat.how = How::Loop { has_memo };
        }
    }
    parser.tree.root = root;
    Ok(parser.tree)
}

struct Parser<'a> {
    names: &'a Names,
    /// The pattern without its quotes, and two zeros.
    chars: Vec<u32>,
    /// The characters of the pattern in `chars`.
    len: usize,
    at: usize,
    flags: u32,
    tree: Tree,
    set_ids: HashMap<Vec<(u32, u32)>, u32>,
    /// The sets of the letters that are equal but for their case.
    cases: HashMap<u32, Vec<(u32, u32)>>,
    /// The greedy loops without an upper bound that no quantifier and no look
    /// behind is around, `Pattern.topClosureNodes`.
    loops: Vec<NodeId>,
}

impl<'a> Parser<'a> {
    fn new(pattern: &[u32], names: &'a Names) -> Self {
        let mut chars = pattern.to_vec();
        chars.extend([0, 0]);
        let mut len = pattern.len();
        if let Some(plain) = without_quotes(&chars, len) {
            chars = plain;
            len = chars.len();
            chars.extend([0, 0]);
        }
        Self {
            names,
            chars,
            len,
            at: 0,
            flags: 0,
            tree: Tree {
                starts_at_chars: pattern.iter().any(|&ch| is_wide(ch)),
                ..Tree::default()
            },
            set_ids: HashMap::new(),
            cases: HashMap::new(),
            loops: Vec::new(),
        }
    }

    fn has(&self, flag: u32) -> bool {
        self.flags & flag != 0
    }

    fn error<T>(&self, description: impl Into<String>) -> Parsed<T> {
        Err(ParseError::Syntax(SyntaxError {
            description: description.into(),
            index: self.at as i64 - 1,
        }))
    }

    // The primitives below move as those of Java do, which decides the index
    // of an error. With comments on, what a method returns is no space and no
    // comment, except for the methods that read what a backslash is before.

    fn char_at(&self, at: usize) -> u32 {
        self.chars.get(at).copied().unwrap_or(0)
    }

    fn peek(&mut self) -> u32 {
        let ch = self.char_at(self.at);
        self.peek_past_spaces(ch)
    }

    fn read(&mut self) -> u32 {
        let mut ch = self.read_raw();
        if !self.has(flag::COMMENTS) {
            return ch;
        }
        while is_space(ch) || ch == code('#') {
            while is_space(ch) {
                ch = self.read_raw();
            }
            if ch == code('#') {
                ch = self.read_raw();
                while ch != 0 && !self.is_line_end(ch) {
                    ch = self.read_raw();
                }
                if ch == 0 && self.at > self.len {
                    self.at = self.len;
                    ch = self.read_raw();
                }
            }
        }
        ch
    }

    fn read_raw(&mut self) -> u32 {
        let ch = self.char_at(self.at);
        self.at += 1;
        ch
    }

    fn next(&mut self) -> u32 {
        let ch = self.next_raw();
        self.peek_past_spaces(ch)
    }

    fn next_raw(&mut self) -> u32 {
        self.at += 1;
        self.char_at(self.at)
    }

    fn peek_past_spaces(&mut self, mut ch: u32) -> u32 {
        if !self.has(flag::COMMENTS) {
            return ch;
        }
        while is_space(ch) || ch == code('#') {
            while is_space(ch) {
                ch = self.next_raw();
            }
            if ch == code('#') {
                ch = self.next_raw();
                while ch != 0 && !self.is_line_end(ch) {
                    ch = self.next_raw();
                }
                if ch == 0 && self.at > self.len {
                    self.at = self.len;
                    ch = self.char_at(self.at);
                }
            }
        }
        ch
    }

    fn is_line_end(&self, ch: u32) -> bool {
        if self.has(flag::UNIX_LINES) {
            ch == code('\n')
        } else {
            is_in(unicode::LINE_ENDS, ch)
        }
    }

    /// Moves past the current character and the next, which it returns.
    fn skip(&mut self) -> u32 {
        let ch = self.char_at(self.at + 1);
        self.at += 2;
        ch
    }

    fn unread(&mut self) {
        self.at = self.at.saturating_sub(1);
    }

    fn add(&mut self, node: Node) -> NodeId {
        let facts = self.facts_of(&node);
        self.tree.nodes.push(node);
        self.tree.facts.push(facts);
        self.tree.nodes.len() as NodeId - 1
    }

    fn facts_of(&self, node: &Node) -> Facts {
        let facts = |id: &NodeId| self.tree.facts[*id as usize];
        let (is_deterministic, is_nullable) = match node {
            Node::Empty
            | Node::Assert(_)
            | Node::Reference { .. }
            | Node::Ahead { .. }
            | Node::Behind { .. } => (true, true),
            Node::Char(_) | Node::Set(_) | Node::LineBreak => (true, false),
            Node::Grapheme => (false, false),
            Node::Sequence(nodes) => (
                nodes.iter().all(|id| facts(id).is_deterministic),
                nodes.iter().all(|id| facts(id).is_nullable),
            ),
            Node::Choice(nodes) => (false, nodes.iter().any(|id| facts(id).is_nullable)),
            Node::Group { body, .. } | Node::Atomic(body) => {
                (facts(body).is_deterministic, facts(body).is_nullable)
            }
            Node::Repeat(repeat) => {
                let body = facts(&repeat.body);
                let is_deterministic = !matches!(repeat.how, How::Loop { .. })
                    && body.is_deterministic
                    && repeat.min == repeat.max
                    && !self.tree.is_run(repeat);
                // an iteration that matches nothing ends a loop before its
                // minimum
                (is_deterministic, repeat.min == 0 || body.is_nullable)
            }
        };
        Facts { is_deterministic, is_nullable }
    }

    fn pattern(&mut self) -> Parsed<NodeId> {
        let mut outer: Vec<Open> = Vec::new();
        let mut open = Open::new(Kind::Pattern, 0, 0);
        loop {
            match char::from_u32(self.peek()) {
                Some('(') => {
                    if let Some(group) = self.open_group()? {
                        outer.push(std::mem::replace(&mut open, group));
                    }
                }
                Some('|') => {
                    self.end_sequence(&mut open);
                    self.next();
                }
                Some('\0') if self.at >= self.len => {
                    self.end_sequence(&mut open);
                    if outer.is_empty() {
                        break;
                    }
                    // a group without its end, which fails there
                    self.close_group(open)?;
                    return self.error("Unexpected internal error");
                }
                Some(')') => {
                    self.end_sequence(&mut open);
                    let Some(parent) = outer.pop() else {
                        break;
                    };
                    let group = self.close_group(std::mem::replace(&mut open, parent))?;
                    open.sequence.push(group);
                }
                Some(ch @ ('?' | '*' | '+')) => {
                    self.next();
                    return self.error(format!("Dangling meta character '{ch}'"));
                }
                _ => {
                    let mut nodes = self.item()?;
                    if let Some(quantifier) = self.quantifier()? {
                        // a literal of several characters ends before one that
                        // has a quantifier, so this is one node or none
                        let body = nodes.pop().unwrap_or_else(|| self.add(Node::Empty));
                        nodes.push(self.repeat(body, &quantifier, How::Atom));
                    }
                    open.sequence.append(&mut nodes);
                }
            }
        }
        if self.at != self.len {
            if self.peek() == code(')') {
                return self.error("Unmatched closing ')'");
            }
            let is_cut = self.at == self.len + 1 && self.len > 0;
            if is_cut && self.char_at(self.len - 1) == code('\\') {
                return self.error("Unescaped trailing backslash");
            }
            return self.error("Unexpected internal error");
        }
        Ok(self.end_choice(open.choice))
    }

    fn end_sequence(&mut self, open: &mut Open) {
        let nodes = std::mem::take(&mut open.sequence);
        let node = match nodes.as_slice() {
            [] => self.add(Node::Empty),
            &[node] => node,
            _ => self.add(Node::Sequence(nodes)),
        };
        open.choice.push(node);
    }

    fn end_choice(&mut self, choice: Vec<NodeId>) -> NodeId {
        match choice.as_slice() {
            &[node] => node,
            _ => self.add(Node::Choice(choice)),
        }
    }

    /// Reads the start of a group, or flags, which are no group.
    fn open_group(&mut self) -> Parsed<Option<Open>> {
        let flags = self.flags;
        let loops = self.loops.len();
        let kind = if self.next() != code('?') {
            self.number_group()
        } else {
            match char::from_u32(self.skip()) {
                Some(':') => Kind::Plain,
                Some('=') => Kind::Ahead { is_negated: false },
                Some('!') => Kind::Ahead { is_negated: true },
                Some('>') => Kind::Atomic,
                Some('<') => {
                    let ch = self.read();
                    if ch == code('=') || ch == code('!') {
                        Kind::Behind { is_negated: ch == code('!'), start: self.at }
                    } else {
                        self.named_group(ch)?
                    }
                }
                Some('$' | '@') => return self.error("Unknown group type"),
                _ => {
                    self.unread();
                    self.read_flags();
                    match char::from_u32(self.read()) {
                        Some(')') => return Ok(None),
                        Some(':') => Kind::Plain,
                        _ => return self.error("Unknown inline modifier"),
                    }
                }
            }
        };
        Ok(Some(Open::new(kind, flags, loops)))
    }

    fn number_group(&mut self) -> Kind {
        self.tree.group_count += 1;
        Kind::Numbered(self.tree.group_count)
    }

    fn named_group(&mut self, first: u32) -> Parsed<Kind> {
        let name = self.group_name(first)?;
        if self.named(&name).is_some() {
            return self.error(format!("Named capturing group <{name}> is already defined"));
        }
        let kind = self.number_group();
        self.tree.names.push((name, self.tree.group_count));
        Ok(kind)
    }

    fn named(&self, name: &str) -> Option<u32> {
        let names = &self.tree.names;
        names
            .iter()
            .find(|(known, _)| known == name)
            .map(|&(_, group)| group)
    }

    /// Reads the name of a group, which starts with `ch`, and its bracket.
    fn group_name(&mut self, mut ch: u32) -> Parsed<String> {
        if !is_letter(ch) {
            return self.error("capturing group name does not start with a Latin letter");
        }
        let mut name = Vec::new();
        while is_letter(ch) || is_digit(ch) {
            name.push(ch);
            ch = self.read();
        }
        if ch != code('>') {
            return self.error("named capturing group is missing trailing '>'");
        }
        Ok(text(&name))
    }

    fn read_flags(&mut self) {
        let mut ch = self.peek();
        while let Some(flags) = flags_of(ch) {
            self.flags |= flags;
            ch = self.next();
        }
        if ch == code('-') {
            ch = self.next();
            while let Some(flags) = flags_of(ch) {
                self.flags &= !flags;
                ch = self.next();
            }
        }
    }

    /// Builds the group `open`, whose content the parser read, and its
    /// quantifier.
    fn close_group(&mut self, open: Open) -> Parsed<NodeId> {
        let body = self.end_choice(open.choice);
        let node = match open.kind {
            Kind::Pattern | Kind::Plain | Kind::Numbered(_) => None,
            Kind::Ahead { is_negated } => Some(Node::Ahead { body, is_negated }),
            Kind::Atomic => Some(Node::Atomic(body)),
            Kind::Behind { is_negated, start } => {
                let Length { min, max, has_max } = self.length_of(body);
                if !has_max {
                    return self.error("Look-behind group does not have an obvious maximum length");
                }
                self.loops.truncate(open.loops);
                let rest = self.chars.get(start..self.len).unwrap_or_default();
                let in_code_points = rest.iter().any(|&ch| is_wide(ch));
                Some(Node::Behind { body, is_negated, min, max, in_code_points })
            }
        };
        if self.read() != code(')') {
            return self.error("Unclosed group");
        }
        self.flags = open.flags;
        let quantifier = self.quantifier()?;
        if let Some(node) = node {
            let node = self.add(node);
            return Ok(match quantifier {
                Some(quantifier) => self.repeat(node, &quantifier, How::Atom),
                None => node,
            });
        }
        let index = match open.kind {
            Kind::Numbered(index) => Some(index),
            _ => None,
        };
        if let Some(quantifier) = &quantifier {
            self.loops.truncate(open.loops);
            let is_deterministic = self.tree.facts[body as usize].is_deterministic;
            if is_deterministic && quantifier.mode != Mode::Possessive && !quantifier.is_optional()
            {
                return Ok(self.repeat(body, quantifier, How::Group(index)));
            }
        }
        let node = match index {
            Some(index) => self.add(Node::Group { index, body }),
            None => body,
        };
        let Some(quantifier) = quantifier else {
            return Ok(node);
        };
        Ok(match quantifier.mode {
            Mode::Possessive => self.repeat(node, &quantifier, How::Atom),
            mode if quantifier.is_optional() => {
                let nothing = self.add(Node::Empty);
                self.add(Node::Choice(match mode {
                    Mode::Lazy => vec![nothing, node],
                    _ => vec![node, nothing],
                }))
            }
            mode => {
                let id = self.repeat(node, &quantifier, How::Loop { has_memo: false });
                if mode == Mode::Greedy && quantifier.max == UNBOUNDED {
                    self.loops.push(id);
                }
                id
            }
        })
    }

    fn repeat(&mut self, body: NodeId, quantifier: &Quantifier, how: How) -> NodeId {
        let &Quantifier { min, max, mode, is_open } = quantifier;
        self.add(Node::Repeat(Repeat { body, min, max, mode, how, is_open }))
    }

    /// Reads a quantifier, if there is one.
    fn quantifier(&mut self) -> Parsed<Option<Quantifier>> {
        let (min, max, is_open) = match char::from_u32(self.peek()) {
            Some('?') => (0, 1, false),
            Some('*') => (0, UNBOUNDED, true),
            Some('+') => (1, UNBOUNDED, true),
            Some('{') => self.bounds()?,
            _ => return Ok(None),
        };
        let mode = match char::from_u32(self.next()) {
            Some('?') => Mode::Lazy,
            Some('+') => Mode::Possessive,
            _ => Mode::Greedy,
        };
        if mode != Mode::Greedy {
            self.next();
        }
        Ok(Some(Quantifier { min, max, mode, is_open }))
    }

    /// Reads `{n,m}` up to its last brace.
    fn bounds(&mut self) -> Parsed<(u32, u32, bool)> {
        let mut ch = self.skip();
        if !is_digit(ch) {
            return self.error("Illegal repetition");
        }
        let min = self.bound(&mut ch)?;
        let mut max = min;
        if ch == code(',') {
            ch = self.read();
            if ch == code('}') {
                self.unread();
                return Ok((min, UNBOUNDED, true));
            }
            max = self.bound(&mut ch)?;
        }
        if ch != code('}') {
            return self.error("Unclosed counted closure");
        }
        if max < min {
            return self.error("Illegal repetition range");
        }
        self.unread();
        Ok((min, max, false))
    }

    /// Reads a number that starts with `ch`, which becomes the character after
    /// it.
    fn bound(&mut self, ch: &mut u32) -> Parsed<u32> {
        let mut number = 0i32;
        while is_digit(*ch) {
            let digit = (*ch - code('0')) as i32;
            let Some(more) = number.checked_mul(10).and_then(|n| n.checked_add(digit)) else {
                return self.error("Illegal repetition range");
            };
            number = more;
            *ch = self.read();
        }
        Ok(number as u32)
    }

    /// Reads what is no group and no operator: a class, an anchor, a character
    /// or a literal of several.
    fn item(&mut self) -> Parsed<Vec<NodeId>> {
        let node = match char::from_u32(self.peek()) {
            Some('[') => {
                self.require_no_canonical()?;
                let class = self.class()?;
                self.property(class)
            }
            Some('^') => {
                self.next();
                let is_unix = self.has(flag::UNIX_LINES);
                Node::Assert(if self.has(flag::MULTILINE) {
                    Assert::LineStart { is_unix }
                } else {
                    Assert::Start
                })
            }
            Some('$') => {
                self.next();
                Node::Assert(Assert::LineEnd {
                    is_unix: self.has(flag::UNIX_LINES),
                    is_multiline: self.has(flag::MULTILINE),
                })
            }
            Some('.') => {
                self.next();
                let set = if self.has(flag::DOT_ALL) {
                    Set::all()
                } else if self.has(flag::UNIX_LINES) {
                    Set::of(&[(0x0A, 0x0A)]).negate()
                } else {
                    Set::of(unicode::LINE_ENDS).negate()
                };
                self.set(set)
            }
            _ => return self.literal(),
        };
        Ok(vec![self.add(node)])
    }

    /// `Pattern.atom`: reads the characters up to one with another meaning, or
    /// up to the one before a quantifier, or an escape that stands for no
    /// character.
    fn literal(&mut self) -> Parsed<Vec<NodeId>> {
        let mut literal = Vec::new();
        // where the last character of the literal starts
        let mut last = 0;
        let mut ch = self.peek();
        loop {
            match char::from_u32(ch) {
                Some('*' | '+' | '?' | '{') => {
                    if literal.len() > 1 {
                        self.at = last;
                        literal.pop();
                    }
                    break;
                }
                Some('$' | '.' | '^' | '(' | '[' | '|' | ')') => break,
                Some('\\') => {
                    ch = self.next_raw();
                    if ch == code('p') || ch == code('P') {
                        if !literal.is_empty() {
                            self.unread();
                            break;
                        }
                        self.require_no_canonical()?;
                        let family = self.family(ch == code('P'))?;
                        let node = self.property(family);
                        return Ok(vec![self.add(node)]);
                    }
                    self.unread();
                    let start = self.at;
                    match self.escape(false, literal.is_empty(), false)? {
                        Escape::Char(c) => {
                            last = start;
                            literal.push(c);
                            ch = self.peek();
                        }
                        escape if literal.is_empty() => {
                            let node = match escape {
                                Escape::Class(class) => self.property(class),
                                Escape::Node(node) => node,
                                _ => Node::Empty,
                            };
                            return Ok(vec![self.add(node)]);
                        }
                        _ => {
                            self.at = start;
                            break;
                        }
                    }
                }
                Some('\0') if self.at >= self.len => break,
                _ => {
                    last = self.at;
                    literal.push(ch);
                    ch = self.next();
                }
            }
        }
        if let &[ch] = literal.as_slice() {
            let single = self.single(ch);
            let node = self.property(single);
            return Ok(vec![self.add(node)]);
        }
        Ok(literal
            .into_iter()
            .map(|ch| {
                let node = self.char_of_literal(ch);
                self.add(node)
            })
            .collect())
    }

    /// A character of a literal of several, whose case Java compares other than
    /// that of a single one.
    fn char_of_literal(&mut self, ch: u32) -> Node {
        if !self.has(flag::IGNORE_CASE) {
            return Node::Char(ch);
        }
        let set = if self.has(flag::UNICODE_CASE) {
            self.of_any_case(unicode::fold(ch))
        } else {
            of_any_ascii_case(ch)
        };
        self.set(set)
    }

    /// `Pattern.single`.
    fn single(&mut self, ch: u32) -> Named {
        if self.has(flag::IGNORE_CASE) {
            if self.has(flag::UNICODE_CASE) {
                let upper = unicode::upper(ch);
                let lower = unicode::lower(upper);
                if upper != lower {
                    return Named::new(self.of_any_case(lower));
                }
            } else if is_letter(ch) {
                return Named { set: of_any_ascii_case(ch), is_basic: true };
            }
        }
        Named { set: Set::of(&[(ch, ch)]), is_basic: !is_wide(ch) }
    }

    /// The characters whose [`unicode::fold`] is `folded`, and `folded`.
    fn of_any_case(&mut self, folded: u32) -> Set {
        let ranges = self.cases.entry(folded).or_insert_with(|| {
            let mut set = Set::of(&[(folded, folded)]);
            let same = unicode::CASES
                .iter()
                .filter(|&&(_, _, fold)| fold == folded);
            same.for_each(|&(code, _, _)| set.add(code, code));
            set.into_ranges()
        });
        Set::of(ranges)
    }

    /// `Pattern.newCharProperty`.
    fn property(&mut self, named: Named) -> Node {
        self.tree.starts_at_chars |= !named.is_basic;
        self.set(named.set)
    }

    fn set(&mut self, set: Set) -> Node {
        let ranges = set.into_ranges();
        if let &[(from, to)] = ranges.as_slice() {
            if from == to {
                return Node::Char(from);
            }
        }
        if let Some(&id) = self.set_ids.get(&ranges) {
            return Node::Set(id);
        }
        let id = self.tree.sets.len() as u32;
        self.tree.sets.push(ranges.clone());
        self.set_ids.insert(ranges, id);
        Node::Set(id)
    }

    /// The flag `c`, which the documentation of `Pattern` does not name, makes a
    /// class match a base character and its marks by their composed form.
    fn require_no_canonical(&self) -> Parsed<()> {
        if self.has(flag::CANONICAL) {
            return self.error("Canonical equivalence of a character class is not supported");
        }
        Ok(())
    }

    /// `Pattern.escape`: reads an escape. The escapes that stand for no
    /// character are errors in a class, unless they stand for a class.
    /// `is_wanted` tells whether the caller can use one that stands for no
    /// character, and `is_range` whether it reads the end of a range.
    fn escape(&mut self, is_in_class: bool, is_wanted: bool, is_range: bool) -> Parsed<Escape> {
        let ch = self.skip();
        let is_unicode = self.has(flag::UNICODE_CLASSES);
        let class = |set: fn() -> Set, basic: &[(u32, u32)]| {
            if is_unicode {
                Named::new(set())
            } else {
                Named::basic(basic)
            }
        };
        let digit = || class(unicode::unicode_digit, unicode::DIGIT);
        let space = || class(unicode::unicode_space, unicode::SPACE);
        let word = || class(unicode::unicode_word, unicode::WORD);
        let Some(c) = char::from_u32(ch) else {
            return Ok(Escape::Char(ch));
        };
        let named = match c {
            '0' => return self.octal(),
            'N' => return self.character_name(),
            'a' => return Ok(Escape::Char(0x07)),
            'c' => {
                if self.at >= self.len {
                    return self.error("Illegal control escape sequence");
                }
                return Ok(Escape::Char(self.read() ^ 64));
            }
            'e' => return Ok(Escape::Char(0x1B)),
            'f' => return Ok(Escape::Char(0x0C)),
            'n' => return Ok(Escape::Char(0x0A)),
            'r' => return Ok(Escape::Char(0x0D)),
            't' => return Ok(Escape::Char(0x09)),
            'u' => return self.unit(),
            'x' => return self.hexadecimal(),
            'v' if is_range => return Ok(Escape::Char(0x0B)),
            'D' => digit().negate(),
            'H' => Named::basic(unicode::HORIZONTAL_SPACE).negate(),
            'S' => space().negate(),
            'V' => Named::basic(unicode::VERTICAL_SPACE).negate(),
            'W' => word().negate(),
            'd' => digit(),
            'h' => Named::basic(unicode::HORIZONTAL_SPACE),
            's' => space(),
            'v' => Named::basic(unicode::VERTICAL_SPACE),
            'w' => word(),
            '1'..='9' | 'A' | 'B' | 'G' | 'R' | 'X' | 'Z' | 'b' | 'k' | 'z' if !is_in_class => {
                return self.zero_width(c, is_wanted, is_unicode);
            }
            'a'..='z' | 'A'..='Z' | '1'..='9' => {
                return self.error("Illegal/unsupported escape sequence");
            }
            _ => return Ok(Escape::Char(ch)),
        };
        Ok(Escape::Class(named))
    }

    /// Reads the rest of an escape that stands for no character of its own.
    fn zero_width(&mut self, c: char, is_wanted: bool, is_unicode: bool) -> Parsed<Escape> {
        let fold = match (self.has(flag::IGNORE_CASE), self.has(flag::UNICODE_CASE)) {
            (false, _) => Fold::None,
            (true, false) => Fold::Ascii,
            (true, true) => Fold::Unicode,
        };
        if c == 'k' {
            if self.read() != code('<') {
                return self.error("\\k is not followed by '<' for named capturing group");
            }
            let first = self.read();
            let name = self.group_name(first)?;
            let Some(group) = self.named(&name) else {
                return self.error(format!("named capturing group <{name}> does not exist"));
            };
            self.tree.has_reference |= is_wanted;
            return Ok(Escape::Node(Node::Reference { group, fold }));
        }
        if !is_wanted {
            return Ok(Escape::Other);
        }
        Ok(Escape::Node(match c {
            '1'..='9' => {
                let group = self.group_number(c as u32 - code('0'));
                self.tree.has_reference = true;
                Node::Reference { group, fold }
            }
            'A' => Node::Assert(Assert::Start),
            'B' => Node::Assert(Assert::Boundary { is_negated: true, is_unicode }),
            'G' => Node::Assert(Assert::Resume),
            'R' => Node::LineBreak,
            'X' => Node::Grapheme,
            'Z' => Node::Assert(Assert::LineEnd {
                is_unix: self.has(flag::UNIX_LINES),
                is_multiline: false,
            }),
            'z' => Node::Assert(Assert::End),
            _ => {
                if self.peek() == code('{') {
                    if self.skip() == code('g') {
                        if self.read() == code('}') {
                            return Ok(Escape::Node(Node::Assert(Assert::GraphemeBoundary)));
                        }
                        return self.error("Illegal/unsupported escape sequence");
                    }
                    self.unread();
                    self.unread();
                }
                Node::Assert(Assert::Boundary { is_negated: false, is_unicode })
            }
        }))
    }

    /// `Pattern.ref`: a number takes a digit more as long as a group that
    /// started has it.
    fn group_number(&mut self, mut number: u32) -> u32 {
        loop {
            let ch = self.peek();
            if !is_digit(ch) {
                return number;
            }
            let longer = number * 10 + (ch - code('0'));
            if longer > self.tree.group_count {
                return number;
            }
            number = longer;
            self.read();
        }
    }

    fn octal(&mut self) -> Parsed<Escape> {
        let Some(first) = octal(self.read()) else {
            return self.error("Illegal octal escape sequence");
        };
        let Some(second) = octal(self.read()) else {
            self.unread();
            return Ok(Escape::Char(first));
        };
        Ok(Escape::Char(match octal(self.read()) {
            Some(third) if first < 4 => first * 64 + second * 8 + third,
            _ => {
                self.unread();
                first * 8 + second
            }
        }))
    }

    fn hexadecimal(&mut self) -> Parsed<Escape> {
        let first = self.read();
        if let Some(high) = hex(first) {
            if let Some(low) = hex(self.read()) {
                return Ok(Escape::Char(high * 16 + low));
            }
        } else if first == code('{') && hex(self.peek()).is_some() {
            let mut number = 0;
            loop {
                let ch = self.read();
                let Some(digit) = hex(ch) else {
                    if ch != code('}') {
                        return self.error("Unclosed hexadecimal escape sequence");
                    }
                    return Ok(Escape::Char(number));
                };
                number = number * 16 + digit;
                if number > char::MAX as u32 {
                    return self.error("Hexadecimal codepoint is too big");
                }
            }
        }
        self.error("Illegal hexadecimal escape sequence")
    }

    /// Reads the four digits of a `\u`, and those of a second one when the two
    /// are the units of one character.
    fn unit(&mut self) -> Parsed<Escape> {
        let unit = self.four_digits()?;
        if (0xD800..0xDC00).contains(&unit) {
            let after = self.at;
            if self.read() == code('\\') && self.read() == code('u') {
                let low = self.four_digits()?;
                if (0xDC00..0xE000).contains(&low) {
                    let pair = 0x1_0000 + ((unit & 0x3FF) << 10) + (low & 0x3FF);
                    return Ok(Escape::Char(pair));
                }
            }
            self.at = after;
        }
        Ok(Escape::Char(unit))
    }

    fn four_digits(&mut self) -> Parsed<u32> {
        let mut number = 0;
        for _ in 0..4 {
            let Some(digit) = hex(self.read()) else {
                return self.error("Illegal Unicode escape sequence");
            };
            number = number * 16 + digit;
        }
        Ok(number)
    }

    fn character_name(&mut self) -> Parsed<Escape> {
        if self.read() != code('{') {
            return self.error("Illegal character name escape sequence");
        }
        let start = self.at;
        while self.read() != code('}') {
            if self.at >= self.len {
                return self.error("Unclosed character name escape sequence");
            }
        }
        let name = self.chars.get(start..self.at - 1).unwrap_or_default();
        match self.names.get(name) {
            Some(&Some(ch)) => Ok(Escape::Char(ch)),
            Some(None) => self.error(format!("Unknown character name [{}]", text(name))),
            None => Err(ParseError::Name(name.to_vec())),
        }
    }

    /// Reads the rest of a `\p` or `\P`.
    fn family(&mut self, is_complement: bool) -> Parsed<Named> {
        let is_letter = self.next() != code('{');
        if is_letter {
            self.unread();
        }
        self.next();
        let name = if is_letter {
            let name = text(&[self.char_at(self.at)]);
            self.read();
            name
        } else {
            let start = self.at;
            // the brace Java puts after the pattern ends the loop
            self.chars[self.len] = code('}');
            while self.read() != code('}') {}
            self.chars[self.len] = 0;
            if self.at > self.len {
                return self.error("Unclosed character family");
            }
            if start + 1 >= self.at {
                return self.error("Empty character family");
            }
            text(&self.chars[start..self.at - 1])
        };
        let family = self.named_family(&name)?;
        if is_complement {
            self.tree.starts_at_chars = true;
            return Ok(family.negate());
        }
        Ok(family)
    }

    fn named_family(&mut self, name: &str) -> Parsed<Named> {
        let ignores_case = self.has(flag::IGNORE_CASE);
        if let Some((property, value)) = name.split_once('=') {
            let property = property.to_lowercase();
            let family = match property.as_str() {
                "sc" | "script" => unicode::script(value).map(Named::new),
                "blk" | "block" => unicode::block_set(value).map(Named::new),
                "gc" | "general_category" => unicode::java_property(value, ignores_case),
                _ => None,
            };
            return match family {
                Some(family) => Ok(family),
                None => self.error(format!(
                    "Unknown Unicode property {{name=<{property}>, value=<{value}>}}"
                )),
            };
        }
        let family = if let Some(name) = name.strip_prefix("In") {
            unicode::block_set(name).map(Named::new)
        } else if let Some(name) = name.strip_prefix("Is") {
            unicode::unicode_property(name, ignores_case)
                .map(Named::new)
                .or_else(|| unicode::java_property(name, ignores_case))
                .or_else(|| unicode::script(name).map(Named::new))
        } else {
            let posix = if self.has(flag::UNICODE_CLASSES) {
                unicode::posix_class(name, ignores_case).map(Named::new)
            } else {
                None
            };
            posix.or_else(|| unicode::java_property(name, ignores_case))
        };
        match family {
            Some(family) => Ok(family),
            None => self.error(format!("Unknown character property name {{{name}}}")),
        }
    }

    /// Reads a class, from its bracket on.
    fn class(&mut self) -> Parsed<Named> {
        let mut outer: Vec<OpenClass> = Vec::new();
        let (mut open, mut ch) = self.open_class(true);
        loop {
            if open.is_intersecting {
                if ch != code(']') && ch != code('&') {
                    let has_bracket = ch == code('[');
                    if !has_bracket {
                        self.unread();
                    }
                    let (operand, first) = self.open_class(has_bracket);
                    outer.push(std::mem::replace(&mut open, operand));
                    ch = first;
                    continue;
                }
                self.intersect(&mut open)?;
            }
            match char::from_u32(ch) {
                Some('[') => {
                    let (inner, first) = self.open_class(true);
                    outer.push(std::mem::replace(&mut open, inner));
                    ch = first;
                    continue;
                }
                Some('&') => {
                    if self.next() == code('&') {
                        ch = self.next();
                        open.is_intersecting = true;
                        continue;
                    }
                    self.unread();
                }
                Some('\0') if self.at >= self.len => {
                    return self.error("Unclosed character class");
                }
                Some(']') if !open.joins.is_empty() || open.has_listed => {
                    if open.has_bracket {
                        self.next();
                    }
                    let Some(parent) = outer.pop() else {
                        return Ok(open.finish());
                    };
                    let class = std::mem::replace(&mut open, parent).finish();
                    if open.is_intersecting {
                        open.right = Some(match open.right.take() {
                            None => class,
                            Some(right) => Named {
                                set: right.set.union(&class.set),
                                is_basic: right.is_basic && class.is_basic,
                            },
                        });
                    } else {
                        open.unite(class);
                    }
                    ch = self.peek();
                    continue;
                }
                _ => {}
            }
            match self.range(&mut open.listed)? {
                Some(range) => open.unite(range),
                None => {
                    open.has_listed = true;
                    open.last = None;
                }
            }
            ch = self.peek();
        }
    }

    /// Starts a class at its bracket, or at the character before it, and
    /// returns its first character.
    fn open_class(&mut self, has_bracket: bool) -> (OpenClass, u32) {
        let mut ch = self.next();
        let is_negated = ch == code('^') && self.char_at(self.at - 1) == code('[');
        if is_negated {
            ch = self.next();
        }
        let open = OpenClass {
            has_bracket,
            is_negated,
            operands: Vec::new(),
            joins: Vec::new(),
            last: None,
            listed: Set::default(),
            has_listed: false,
            is_intersecting: false,
            right: None,
        };
        (open, ch)
    }

    /// Intersects the class so far with the operand after its `&&`, or with its
    /// own last operand when nothing is there.
    fn intersect(&self, open: &mut OpenClass) -> Parsed<()> {
        open.is_intersecting = false;
        if std::mem::take(&mut open.has_listed) {
            if open.joins.is_empty() {
                open.last = Some(Operand::Listed);
            }
            open.joins.push((Join::Union, Operand::Listed));
        }
        let right = open.right.take().map(|right| open.push(right));
        open.last = right.or(open.last);
        match (open.last, open.joins.is_empty()) {
            (Some(last), _) => open.joins.push((Join::Intersection, last)),
            (None, true) => return self.error("Bad class syntax"),
            (None, false) => return self.error("Bad intersection syntax"),
        }
        Ok(())
    }

    /// `Pattern.range`: reads a character, a range or a class named by an
    /// escape. Lists a character that Java keeps in a table, and returns
    /// `None`.
    fn range(&mut self, listed: &mut Set) -> Parsed<Option<Named>> {
        let mut ch = self.peek();
        if ch == code('\\') {
            ch = self.next_raw();
            if ch == code('p') || ch == code('P') {
                return self.family(ch == code('P')).map(Some);
            }
            let is_range = self.char_at(self.at + 1) == code('-');
            self.unread();
            match self.escape(true, true, is_range)? {
                Escape::Char(c) => ch = c,
                Escape::Class(class) => return Ok(Some(class)),
                Escape::Node(_) | Escape::Other => {
                    return self.error("Illegal/unsupported escape sequence");
                }
            }
        } else {
            self.next();
        }
        if self.peek() == code('-') {
            let after = self.char_at(self.at + 1);
            if after != code('[') && after != code(']') {
                self.next();
                let mut end = self.peek();
                if end == code('\\') {
                    end = match self.escape(true, false, true)? {
                        Escape::Char(c) if c >= ch => c,
                        _ => return self.error("Illegal character range"),
                    };
                } else {
                    self.next();
                }
                if end < ch {
                    return self.error("Illegal character range");
                }
                return Ok(Some(self.range_of(ch, end)));
            }
        }
        // Java has no room in the table for a letter with another case above it
        let is_listed = ch < 0x100
            && !(self.has(flag::IGNORE_CASE)
                && self.has(flag::UNICODE_CASE)
                && matches!(
                    ch,
                    0xFF | 0xB5 | 0x49 | 0x69 | 0x53 | 0x73 | 0x4B | 0x6B | 0xC5 | 0xE5
                ));
        if !is_listed {
            return Ok(Some(self.single(ch)));
        }
        listed.add(ch, ch);
        if self.has(flag::IGNORE_CASE) {
            if ch < 0x80 {
                listed.add_all(&of_any_ascii_case(ch));
            } else if self.has(flag::UNICODE_CASE) {
                let (lower, upper) = (unicode::lower(ch), unicode::upper(ch));
                listed.add(lower, lower);
                listed.add(upper, upper);
            }
        }
        Ok(None)
    }

    fn range_of(&self, from: u32, to: u32) -> Named {
        let mut set = Set::of(&[(from, to)]);
        if !self.has(flag::IGNORE_CASE) {
            let is_basic = to < 0xD800 || from > 0xDFFF && to < 0x1_0000;
            return Named { set, is_basic };
        }
        let has = |code: u32| (from..=to).contains(&code);
        if self.has(flag::UNICODE_CASE) {
            for &(code, upper, fold) in unicode::CASES.iter() {
                if has(upper) || has(fold) {
                    set.add(code, code);
                }
            }
        } else {
            for letter in 'a'..='z' {
                let (lower, upper) = (code(letter), code(letter.to_ascii_uppercase()));
                if has(lower) || has(upper) {
                    set.add(lower, lower);
                    set.add(upper, upper);
                }
            }
        }
        Named::new(set)
    }

    /// The lengths of the texts `body` matches, `Node.study`. They are Java's
    /// down to the overflow of its sums, which decides the texts a look behind
    /// tries.
    fn length_of(&self, body: NodeId) -> Length {
        enum Step {
            Visit(NodeId),
            /// The end of what an atom studies on its own: adds what a choice
            /// left for the end, and restores what the outer nodes left.
            End {
                rest: Length,
            },
            /// The end of the body of an optional node.
            EndOptional {
                min: i32,
            },
            EndRepeat {
                min: i32,
                max: i32,
                before: Length,
            },
            /// The end of an alternative of `choice`, the one before `next`.
            EndAlternative {
                choice: NodeId,
                next: usize,
                before: Length,
                best: Length,
                rest: Length,
            },
        }
        let mut now = Length::ZERO;
        // what a choice adds once its successors are known
        let mut rest = Length::ZERO;
        let mut steps = vec![Step::Visit(body)];
        while let Some(step) = steps.pop() {
            match step {
                Step::Visit(id) => match &self.tree.nodes[id as usize] {
                    Node::Empty | Node::Assert(_) | Node::Ahead { .. } | Node::Behind { .. } => {}
                    Node::Char(_) | Node::Set(_) => now = now.plus(1, 1),
                    Node::LineBreak => now = now.plus(1, 2),
                    Node::Grapheme => now = now.plus(1, 0),
                    Node::Reference { .. } => now.has_max = false,
                    Node::Sequence(nodes) => {
                        steps.extend(nodes.iter().rev().map(|&id| Step::Visit(id)));
                    }
                    Node::Group { body, .. } => steps.push(Step::Visit(*body)),
                    Node::Atomic(body) => {
                        steps.push(Step::End { rest });
                        steps.push(Step::Visit(*body));
                        rest = Length::ZERO;
                    }
                    Node::Choice(nodes) => {
                        steps.push(Step::EndAlternative {
                            choice: id,
                            next: 1,
                            before: now,
                            best: Length { min: i32::MAX, max: -1, has_max: now.has_max },
                            rest,
                        });
                        steps.push(Step::Visit(nodes[0]));
                        (now, rest) = (Length::ZERO, Length::ZERO);
                    }
                    Node::Repeat(repeat) => {
                        let (min, max) = (repeat.min as i32, repeat.max as i32);
                        if matches!(repeat.how, How::Loop { .. }) {
                            now.has_max = false;
                        } else if self.tree.is_run(repeat) {
                            now = now.plus(min, if now.has_max { max } else { 0 });
                        } else {
                            if (min, max) == (0, 1) {
                                steps.push(Step::EndOptional { min: now.min });
                            } else {
                                steps.push(Step::EndRepeat { min, max, before: now });
                                now = Length::ZERO;
                            }
                            steps.push(Step::End { rest });
                            steps.push(Step::Visit(repeat.body));
                            rest = Length::ZERO;
                        }
                    }
                },
                Step::End { rest: outer } => {
                    now = now.and(rest);
                    rest = outer;
                }
                Step::EndOptional { min } => now.min = min,
                Step::EndRepeat { min, max, before } => {
                    let shortest = now.min.wrapping_mul(min).wrapping_add(before.min);
                    now.min = if shortest < before.min {
                        0x0FFF_FFFF
                    } else {
                        shortest
                    };
                    now.has_max &= before.has_max;
                    if now.has_max {
                        now.max = now.max.wrapping_mul(max).wrapping_add(before.max);
                        now.has_max = now.max >= before.max;
                    }
                }
                Step::EndAlternative { choice, next, before, mut best, rest: outer } => {
                    now = now.and(rest);
                    best.min = best.min.min(now.min);
                    best.max = best.max.max(now.max);
                    best.has_max &= now.has_max;
                    (now, rest) = (Length::ZERO, Length::ZERO);
                    let Node::Choice(nodes) = &self.tree.nodes[choice as usize] else {
                        continue;
                    };
                    if let Some(&node) = nodes.get(next) {
                        steps.push(Step::EndAlternative {
                            choice,
                            next: next + 1,
                            before,
                            best,
                            rest: outer,
                        });
                        steps.push(Step::Visit(node));
                    } else {
                        rest = outer.and(before.and(best));
                    }
                }
            }
        }
        now.and(rest)
    }
}

impl Quantifier {
    fn is_optional(&self) -> bool {
        (self.min, self.max) == (0, 1)
    }
}

/// The lengths of the texts a node matches, in characters.
#[derive(Copy, Clone, Debug)]
struct Length {
    min: i32,
    max: i32,
    has_max: bool,
}

impl Length {
    const ZERO: Self = Self { min: 0, max: 0, has_max: true };

    fn plus(self, min: i32, max: i32) -> Self {
        self.and(Self { min, max, has_max: true })
    }

    fn and(self, other: Self) -> Self {
        Self {
            min: self.min.wrapping_add(other.min),
            max: self.max.wrapping_add(other.max),
            has_max: self.has_max && other.has_max,
        }
    }
}

fn is_space(ch: u32) -> bool {
    is_in(unicode::SPACE, ch)
}

fn flags_of(ch: u32) -> Option<u32> {
    Some(match char::from_u32(ch)? {
        'i' => flag::IGNORE_CASE,
        'm' => flag::MULTILINE,
        's' => flag::DOT_ALL,
        'd' => flag::UNIX_LINES,
        'u' => flag::UNICODE_CASE,
        'c' => flag::CANONICAL,
        'x' => flag::COMMENTS,
        'U' => flag::UNICODE_CLASSES | flag::UNICODE_CASE,
        _ => return None,
    })
}

/// The character `ch` in both cases when it is an ASCII letter.
fn of_any_ascii_case(ch: u32) -> Set {
    let mut set = Set::of(&[(ch, ch)]);
    if is_letter(ch) {
        set.add(ch ^ 0x20, ch ^ 0x20);
    }
    set
}

/// `Pattern.RemoveQEQuoting`: the first `len` of `chars`, which two zeros
/// follow, with an escape for each character between `\Q` and `\E` that has a
/// meaning. `None` when nothing is quoted.
fn without_quotes(chars: &[u32], len: usize) -> Option<Vec<u32>> {
    const BACKSLASH: u32 = code('\\');
    let mut at = 0;
    loop {
        if at + 1 >= len {
            return None;
        }
        at += match (chars[at], chars[at + 1]) {
            (BACKSLASH, next) if next == code('Q') => break,
            (BACKSLASH, _) => 2,
            _ => 1,
        };
    }
    let mut plain = chars[..at].to_vec();
    at += 2;
    let (mut is_quoted, mut is_first) = (true, true);
    while at < len {
        let ch = chars[at];
        at += 1;
        if ch >= 0x80 || is_letter(ch) {
            plain.push(ch);
        } else if is_digit(ch) {
            if is_first {
                // the digit would continue an escape before the quote
                plain.extend([BACKSLASH, code('x'), code('3')]);
            }
            plain.push(ch);
        } else if ch != BACKSLASH {
            if is_quoted {
                plain.push(BACKSLASH);
            }
            plain.push(ch);
        } else if is_quoted {
            if chars[at] == code('E') {
                at += 1;
                is_quoted = false;
            } else {
                plain.extend([BACKSLASH, BACKSLASH]);
            }
        } else if chars[at] == code('Q') {
            at += 1;
            is_quoted = true;
            is_first = true;
            continue;
        } else {
            plain.push(ch);
            if at != len {
                plain.push(chars[at]);
                at += 1;
            }
        }
        is_first = false;
    }
    Some(plain)
}
