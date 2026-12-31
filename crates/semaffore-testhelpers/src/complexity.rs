//! Cognitive complexity of Rust functions by the published definition.
//!
//! It counts nesting, which Clippy's lint does not. Test support only: `tests/complexity.rs` of the relay crate holds
//! the sources of the repository to it, and `examples/complexity.rs` of this crate prints the list.

use std::path::{Path, PathBuf};

use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::visit::{self, Visit};
use syn::{
    Attribute, BinOp, Block, Expr, ExprIf, Ident, ImplItemFn, ItemFn, ItemImpl, ItemTrait, Local,
    Macro, ReturnType, Signature, Stmt, Token, TraitItemFn, Type, Visibility,
};

/// One function or method and its score.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Scored {
    /// The name, with the type of its `impl` block in front (`Type::name`).
    pub name: String,
    /// The cognitive complexity.
    pub score: u32,
}

/// The limit of [`over_the_limit`] that the repository is held to.
pub const LIMIT: u32 = 15;

/// The number of Rust files under `root` and `score  file  function` of every function in them over [`LIMIT`].
///
/// Highest score first; product code, tests, benches, fuzz targets and test support alike. Hidden folders and the build
/// folders of cargo (those with a `CACHEDIR.TAG`) are not sources.
///
/// # Errors
///
/// Returns the error of a folder or file that cannot be read or parsed.
///
/// ```
/// use semaffore_testhelpers::complexity::over_the_limit;
///
/// // the folder of this repository
/// let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
/// let (files, _over) = over_the_limit(&root)?;
/// assert!(files > 100);
/// # Ok::<(), std::io::Error>(())
/// ```
pub fn over_the_limit(root: &Path) -> std::io::Result<(usize, Vec<String>)> {
    let mut files = Vec::new();
    sources(root, &mut files)?;

    let mut over: Vec<(u32, String)> = Vec::new();
    for file in &files {
        let name = file.strip_prefix(root).unwrap_or(file).display();
        let scored =
            complexity_of(&std::fs::read_to_string(file)?).map_err(std::io::Error::other)?;
        over.extend(
            scored
                .into_iter()
                .filter(|scored| scored.score > LIMIT)
                .map(|scored| (scored.score, format!("{name}  {}", scored.name))),
        );
    }
    over.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let over = over
        .into_iter()
        .map(|(score, place)| format!("{score:>3}  {place}"))
        .collect();
    Ok((files.len(), over))
}

/// Adds the Rust files under `directory` to `found`.
fn sources(directory: &Path, found: &mut Vec<PathBuf>) -> std::io::Result<()> {
    for entry in std::fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() {
            if !entry.file_name().as_encoded_bytes().starts_with(b".")
                && !path.join("CACHEDIR.TAG").exists()
            {
                sources(&path, found)?;
            }
        } else if path.extension().is_some_and(|extension| extension == "rs") {
            found.push(path);
        }
    }
    Ok(())
}

/// Every function and method of a source file that has a body, in the order they start.
///
/// Each `if`, `match`, loop and `let ... else` adds one, plus one for each level it is nested in. Each `else` and
/// `else if` adds one. A run of like boolean operators adds one, a labelled `break` or `continue` adds one, and a
/// function that calls itself adds one (in an `impl` or trait, only as `Self::name` or `self.name`). Closures and nested
/// functions raise the nesting.
///
/// The arguments of a macro are read when they parse as items, a list of expressions, statements, or functions whose
/// parameter lists are not Rust (`proptest!`), and are skipped otherwise. In a function body they count towards that
/// function; outside one, each function in them is listed, and expressions or statements (`fuzz_target!`) are listed
/// under the macro's name, a closure of their own being the function itself.
///
/// # Errors
///
/// Returns the parser's error when `source` is not a Rust source file.
///
/// ```
/// use semaffore_testhelpers::complexity::complexity_of;
///
/// let scored = complexity_of("fn any(all: &[bool]) { for one in all { if *one {} } }")?;
/// assert_eq!(scored[0].score, 3);
/// # Ok::<(), syn::Error>(())
/// ```
pub fn complexity_of(source: &str) -> Result<Vec<Scored>, syn::Error> {
    let file = syn::parse_file(source)?;
    let mut finder = Finder::default();
    finder.visit_file(&file);
    Ok(finder.found)
}

/// Walks a file for its functions.
#[derive(Default)]
struct Finder {
    owner: Option<String>,
    /// Inside an `impl` or trait, where a bare `name()` is not the method itself.
    member: bool,
    /// Inside a function body, whose score already holds what its macros hold.
    inside: bool,
    found: Vec<Scored>,
}

impl Finder {
    /// A macro outside every function: its expressions and statements have no function to count towards.
    fn loose(&mut self, name: String, held: &Held) {
        let mut body = Body::new(name.clone(), false);
        match held {
            Held::Expressions(all) => all.iter().for_each(|one| body.whole(one)),
            Held::Statements(all) => all.iter().for_each(|one| body.visit_stmt(one)),
            Held::Items(_) | Held::Functions(_) => {}
        }
        let score = body.total();
        if score > 0 {
            self.found.push(Scored { name, score });
        }
    }

    /// Lists the functions written inside the arguments of a macro.
    fn held(&mut self, held: &Held) {
        match held {
            Held::Items(file) => self.visit_file(file),
            Held::Expressions(all) => all.iter().for_each(|one| self.visit_expr(one)),
            Held::Statements(all) => all.iter().for_each(|one| self.visit_stmt(one)),
            Held::Functions(all) => {
                for one in all {
                    self.score(&one.name, &one.body);
                    self.within(|finder| finder.visit_block(&one.body));
                }
            }
        }
    }

    fn within(&mut self, walk: impl FnOnce(&mut Self)) {
        let outer = std::mem::replace(&mut self.inside, true);
        walk(self);
        self.inside = outer;
    }

    fn add(&mut self, signature: &Signature, body: &Block) {
        self.score(&signature.ident, body);
    }

    fn score(&mut self, ident: &Ident, body: &Block) {
        let own = ident.to_string();
        let name = self
            .owner
            .as_ref()
            .map_or_else(|| own.clone(), |owner| format!("{owner}::{own}"));
        let mut body_score = Body::new(own, self.member);
        body_score.visit_block(body);
        self.found.push(Scored {
            name,
            score: body_score.total(),
        });
    }
}

impl<'ast> Visit<'ast> for Finder {
    fn visit_item_impl(&mut self, item: &'ast ItemImpl) {
        let owner = match &*item.self_ty {
            Type::Path(path) => path.path.segments.last().map(|last| last.ident.to_string()),
            _ => None,
        };
        let outer = std::mem::replace(&mut self.owner, owner);
        let member = std::mem::replace(&mut self.member, true);
        visit::visit_item_impl(self, item);
        self.member = member;
        self.owner = outer;
    }

    fn visit_item_trait(&mut self, item: &'ast ItemTrait) {
        let member = std::mem::replace(&mut self.member, true);
        visit::visit_item_trait(self, item);
        self.member = member;
    }

    fn visit_item_fn(&mut self, item: &'ast ItemFn) {
        // a function nested in a method is a free one again
        let member = std::mem::replace(&mut self.member, false);
        self.add(&item.sig, &item.block);
        self.within(|finder| visit::visit_item_fn(finder, item));
        self.member = member;
    }

    fn visit_impl_item_fn(&mut self, item: &'ast ImplItemFn) {
        self.add(&item.sig, &item.block);
        self.within(|finder| visit::visit_impl_item_fn(finder, item));
    }

    fn visit_trait_item_fn(&mut self, item: &'ast TraitItemFn) {
        if let Some(body) = &item.default {
            self.add(&item.sig, body);
        }
        self.within(|finder| visit::visit_trait_item_fn(finder, item));
    }

    fn visit_macro(&mut self, call: &'ast Macro) {
        let Some(held) = Held::read(call) else {
            return;
        };
        if !self.inside {
            let last = call.path.segments.last();
            if let Some(last) = last {
                self.loose(format!("{}!", last.ident), &held);
            }
        }
        self.held(&held);
    }
}

/// What the arguments of a macro hold, when they are Rust the parser knows.
enum Held {
    Items(syn::File),
    Expressions(Vec<Expr>),
    Statements(Vec<Stmt>),
    Functions(Vec<Loose>),
}

impl Held {
    fn read(call: &Macro) -> Option<Self> {
        if let Ok(file) = call.parse_body::<syn::File>() {
            return Some(Self::Items(file));
        }
        if let Ok(all) = call.parse_body_with(Punctuated::<Expr, Token![,]>::parse_terminated) {
            return Some(Self::Expressions(all.into_iter().collect()));
        }
        if let Ok(all) = call.parse_body_with(Block::parse_within) {
            return Some(Self::Statements(all));
        }
        let all = call.parse_body::<LooseFunctions>().ok()?;
        Some(Self::Functions(all.0))
    }
}

/// A function whose parameter list is not read, such as `fn holds(one in any::<u8>()) {}` of `proptest!`.
struct Loose {
    name: Ident,
    body: Block,
}

struct LooseFunctions(Vec<Loose>);

impl Parse for LooseFunctions {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        input.call(Attribute::parse_inner)?;
        let mut all = Vec::new();
        while !input.is_empty() {
            input.call(Attribute::parse_outer)?;
            input.parse::<Visibility>()?;
            input.parse::<Token![fn]>()?;
            let name = input.parse()?;
            let parameters;
            syn::parenthesized!(parameters in input);
            parameters.step(|cursor| {
                let mut rest = *cursor;
                while let Some((_, next)) = rest.token_tree() {
                    rest = next;
                }
                Ok(((), rest))
            })?;
            input.parse::<ReturnType>()?;
            let body = input.parse()?;
            all.push(Loose { name, body });
        }
        Ok(Self(all))
    }
}

/// The score of one function body as it is walked.
struct Body {
    name: String,
    member: bool,
    score: u32,
    nesting: u32,
    recursed: bool,
}

impl Body {
    const fn new(name: String, member: bool) -> Self {
        Self {
            name,
            member,
            score: 0,
            nesting: 0,
            recursed: false,
        }
    }

    fn total(&self) -> u32 {
        self.score.saturating_add(u32::from(self.recursed))
    }

    const fn one(&mut self) {
        self.score = self.score.saturating_add(1);
    }

    /// A branch or loop: one, and one for each level around it.
    const fn structural(&mut self) {
        self.one();
        self.score = self.score.saturating_add(self.nesting);
    }

    fn nested(&mut self, walk: impl FnOnce(&mut Self)) {
        self.nesting = self.nesting.saturating_add(1);
        walk(self);
        self.nesting = self.nesting.saturating_sub(1);
    }

    fn branches(&mut self, chain: &ExprIf) {
        self.visit_expr(&chain.cond);
        self.nested(|body| body.visit_block(&chain.then_branch));
        let Some((_, other)) = &chain.else_branch else {
            return;
        };
        self.one();
        match &**other {
            Expr::If(next) => self.branches(next),
            last => self.nested(|body| body.visit_expr(last)),
        }
    }

    /// The `&&` and `||` of one boolean expression from left to right, `true` for `&&`.
    fn operators(&mut self, expr: &Expr, found: &mut Vec<bool>) {
        match expr {
            Expr::Binary(binary) if is_boolean(&binary.op) => {
                self.operators(&binary.left, found);
                found.push(matches!(binary.op, BinOp::And(_)));
                self.operators(&binary.right, found);
            }
            other => self.visit_expr(other),
        }
    }

    fn runs(&mut self, expr: &Expr) {
        let mut found = Vec::new();
        self.operators(expr, &mut found);
        found.dedup();
        for _ in found {
            self.one();
        }
    }

    /// An expression that is all a macro holds: a closure is the function itself.
    fn whole(&mut self, expr: &Expr) {
        match expr {
            Expr::Closure(closure) => self.visit_expr(&closure.body),
            other => self.visit_expr(other),
        }
    }

    /// The arguments of a macro in a body count towards the function around them.
    fn held(&mut self, held: &Held) {
        match held {
            Held::Items(file) => self.visit_file(file),
            Held::Expressions(all) => all.iter().for_each(|one| self.visit_expr(one)),
            Held::Statements(all) => all.iter().for_each(|one| self.visit_stmt(one)),
            Held::Functions(all) => all
                .iter()
                .for_each(|one| self.nested(|body| body.visit_block(&one.body))),
        }
    }

    fn calls(&mut self, function: &Expr) {
        let Expr::Path(path) = function else {
            return;
        };
        let segments = &path.path.segments;
        let own = (segments.len() == 1 && !self.member)
            || (segments.len() == 2 && segments.first().is_some_and(|first| first.ident == "Self"));
        self.recursed |= own && segments.last().is_some_and(|last| last.ident == self.name);
    }

    fn branch_or_loop(&mut self, expr: &Expr) {
        match expr {
            Expr::If(chain) => {
                self.structural();
                self.branches(chain);
            }
            Expr::Match(choice) => {
                self.structural();
                self.visit_expr(&choice.expr);
                self.nested(|body| choice.arms.iter().for_each(|arm| body.visit_arm(arm)));
            }
            Expr::While(looped) => {
                self.structural();
                self.visit_expr(&looped.cond);
                self.nested(|body| body.visit_block(&looped.body));
            }
            Expr::ForLoop(looped) => {
                self.structural();
                self.visit_expr(&looped.expr);
                self.nested(|body| body.visit_block(&looped.body));
            }
            Expr::Loop(looped) => {
                self.structural();
                self.nested(|body| body.visit_block(&looped.body));
            }
            other => visit::visit_expr(self, other),
        }
    }
}

const fn is_boolean(op: &BinOp) -> bool {
    matches!(op, BinOp::And(_) | BinOp::Or(_))
}

impl<'ast> Visit<'ast> for Body {
    fn visit_expr(&mut self, expr: &'ast Expr) {
        match expr {
            Expr::Closure(closure) => self.nested(|body| body.visit_expr(&closure.body)),
            Expr::Binary(binary) if is_boolean(&binary.op) => self.runs(expr),
            Expr::Break(jump) => {
                self.score = self.score.saturating_add(u32::from(jump.label.is_some()));
                visit::visit_expr(self, expr);
            }
            Expr::Continue(jump) => {
                self.score = self.score.saturating_add(u32::from(jump.label.is_some()));
            }
            Expr::Call(call) => {
                self.calls(&call.func);
                visit::visit_expr(self, expr);
            }
            Expr::MethodCall(call) => {
                self.recursed |= call.method == self.name.as_str()
                    && matches!(&*call.receiver, Expr::Path(path) if path.path.is_ident("self"));
                visit::visit_expr(self, expr);
            }
            other => self.branch_or_loop(other),
        }
    }

    fn visit_local(&mut self, local: &'ast Local) {
        let Some(init) = &local.init else {
            return;
        };
        self.visit_expr(&init.expr);
        if let Some((_, diverge)) = &init.diverge {
            self.structural();
            self.nested(|body| body.visit_expr(diverge));
        }
    }

    fn visit_item_fn(&mut self, item: &'ast ItemFn) {
        self.nested(|body| body.visit_block(&item.block));
    }

    fn visit_macro(&mut self, call: &'ast Macro) {
        if let Some(held) = Held::read(call) {
            self.held(&held);
        }
    }
}
