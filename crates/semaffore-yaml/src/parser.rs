use std::ffi::CStr;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::ptr::NonNull;

use libyaml_rs::{
    yaml_error_type_t, yaml_event_delete, yaml_event_t, yaml_event_type_t, yaml_mapping_style_t,
    yaml_mark_t, yaml_parser_delete, yaml_parser_initialize, yaml_parser_parse, yaml_parser_scan,
    yaml_parser_set_input_string, yaml_parser_t, yaml_scalar_style_t, yaml_sequence_style_t,
    yaml_token_delete, yaml_token_t, yaml_token_type_t,
};

use crate::{
    CollectionStyle, Error, Event, Mark, Marked, ScalarStyle, Token, TokenFault, TokenKind,
};

/// The events of one input, one at a time.
///
/// ```
/// use semaffore_yaml::{Event, Parser};
///
/// let mut parser = Parser::new(b"a: 1")?;
/// assert_eq!(parser.next_event()?.map(|m| m.event), Some(Event::StreamStart));
/// # Ok::<(), semaffore_yaml::Error>(())
/// ```
///
/// The parser borrows its input:
///
/// ```compile_fail
/// let mut parser = {
///     let text = String::from("a: 1");
///     semaffore_yaml::Parser::new(text.as_bytes()).unwrap()
/// };
/// parser.next_event();
/// ```
///
/// It stays on its thread (the raw pointer makes it neither `Send` nor `Sync`):
///
/// ```compile_fail
/// fn send<T: Send>() {}
/// send::<semaffore_yaml::Parser<'static>>();
/// ```
///
/// ```compile_fail
/// fn sync<T: Sync>() {}
/// sync::<semaffore_yaml::Parser<'static>>();
/// ```
pub struct Parser<'input> {
    /// An initialised parser on the heap, owned by this value. It never moves: the library keeps a pointer to the parser
    /// inside the parser. A raw pointer, not a `Box`, so that moving this value does not assert a unique borrow.
    raw: NonNull<yaml_parser_t>,
    /// The stream has ended or failed.
    done: bool,
    /// The library reads the input through a pointer until the parser is deleted.
    input: PhantomData<&'input [u8]>,
}

impl std::fmt::Debug for Parser<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Parser")
            .field("done", &self.done)
            .finish_non_exhaustive()
    }
}

/// The scanner tokens of one input, one at a time: what the library reads ahead of its events. A parser of its own,
/// because the library can not give both from one.
///
/// ```
/// use semaffore_yaml::{TokenKind, Tokens};
///
/// let mut tokens = Tokens::new(b"a")?;
/// let first = tokens.next_token().map_err(|fault| fault.problem)?;
/// assert_eq!(first.map(|token| token.kind), Some(TokenKind::Other));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[derive(Debug)]
pub struct Tokens<'input>(Parser<'input>);

/// A scanned token, freed when dropped.
struct RawToken(yaml_token_t);

impl Drop for RawToken {
    #[expect(unsafe_code, reason = "frees the strings the library allocated")]
    fn drop(&mut self) {
        // SAFETY: `self.0` was filled by a successful `yaml_parser_scan` and is deleted only here, once
        unsafe { yaml_token_delete(&raw mut self.0) };
    }
}

impl<'input> Tokens<'input> {
    /// A scanner of `input`, as [`Parser::new`].
    ///
    /// # Errors
    /// [`Error::Memory`] when the library can not set itself up.
    pub fn new(input: &'input [u8]) -> Result<Self, Error> {
        Parser::new(input).map(Self)
    }

    /// The next token; `None` after the end of the stream or a fault.
    ///
    /// # Errors
    /// The scanner can not read on.
    #[expect(unsafe_code, reason = "libyaml-rs has the C API of libyaml")]
    pub fn next_token(&mut self) -> Result<Option<Token>, TokenFault> {
        if self.0.done {
            return Ok(None);
        }
        let mut slot = MaybeUninit::<yaml_token_t>::uninit();
        // SAFETY: the parser is initialised with a live input and only ever scans, and `slot` is writable memory for one
        // token
        let scanned = unsafe { yaml_parser_scan(self.0.raw.as_ptr(), slot.as_mut_ptr()) };
        if !scanned.ok {
            self.0.done = true;
            // a failed scan leaves no token to free
            return Err(self.fault());
        }
        // SAFETY: `yaml_parser_scan` zeroes the whole token before anything else and then fills it
        let raw = RawToken(unsafe { slot.assume_init() });
        let kind = match raw.0.type_ {
            yaml_token_type_t::YAML_NO_TOKEN => {
                self.0.done = true;
                return Ok(None);
            }
            yaml_token_type_t::YAML_STREAM_END_TOKEN => {
                self.0.done = true;
                TokenKind::StreamEnd
            }
            yaml_token_type_t::YAML_BLOCK_END_TOKEN => TokenKind::BlockEnd,
            _ => TokenKind::Other,
        };
        Ok(Some(Token {
            kind,
            start: mark(raw.0.start_mark),
        }))
    }

    /// Where the token that could not be read starts.
    #[expect(unsafe_code, reason = "reads the error fields of the parser")]
    fn fault(&self) -> TokenFault {
        let problem = match self.0.fault() {
            Error::Syntax { problem, .. } => problem,
            Error::Memory => "out of memory",
            Error::NotUtf8 { .. } => "invalid UTF-8",
        };
        // SAFETY: the parser is initialised, and nothing writes to it while this shared borrow of `self` lives
        let parser = unsafe { self.0.raw.as_ref() };
        let start = (parser.error == yaml_error_type_t::YAML_SCANNER_ERROR).then(|| {
            // a fault without a context of its own is at the character it was found on
            mark(if parser.context.is_null() {
                parser.problem_mark
            } else {
                parser.context_mark
            })
        });
        TokenFault { problem, start }
    }
}

/// A parsed event, freed when dropped.
struct Raw(yaml_event_t);

impl Drop for Raw {
    #[expect(unsafe_code, reason = "frees the strings the library allocated")]
    fn drop(&mut self) {
        // SAFETY: `self.0` was filled by a successful `yaml_parser_parse` and is deleted only here, once
        unsafe { yaml_event_delete(&raw mut self.0) };
    }
}

impl<'input> Parser<'input> {
    /// A parser of `input`: UTF-8, or UTF-16 with its byte order mark.
    ///
    /// # Errors
    /// [`Error::Memory`] when the library can not set itself up.
    #[expect(unsafe_code, reason = "libyaml-rs has the C API of libyaml")]
    pub fn new(input: &'input [u8]) -> Result<Self, Error> {
        let size = u64::try_from(input.len()).map_err(|_| Error::Memory)?;
        let place = Box::into_raw(Box::new(MaybeUninit::<yaml_parser_t>::uninit()));
        let Some(raw) = NonNull::new(place.cast::<yaml_parser_t>()) else {
            return Err(Error::Memory);
        };
        // SAFETY: `raw` points to writable memory of the size and alignment of a parser
        let ready = unsafe { yaml_parser_initialize(raw.as_ptr()) };
        if !ready.ok {
            // SAFETY: `place` came from `Box::into_raw` above and nothing else holds it
            drop(unsafe { Box::from_raw(place) });
            return Err(Error::Memory);
        }
        // SAFETY: the parser is initialised and has no input yet; `input` is valid for `size` bytes for `'input`, which
        // this value can not outlive
        unsafe { yaml_parser_set_input_string(raw.as_ptr(), input.as_ptr(), size) };
        Ok(Self {
            raw,
            done: false,
            input: PhantomData,
        })
    }

    /// The next event; `None` after [`Event::StreamEnd`] or an error.
    ///
    /// # Errors
    /// The input is not YAML.
    #[expect(unsafe_code, reason = "libyaml-rs has the C API of libyaml")]
    pub fn next_event(&mut self) -> Result<Option<Marked>, Error> {
        if self.done {
            return Ok(None);
        }
        let mut slot = MaybeUninit::<yaml_event_t>::uninit();
        // SAFETY: the parser is initialised with a live input, and `slot` is writable memory for one event
        let parsed = unsafe { yaml_parser_parse(self.raw.as_ptr(), slot.as_mut_ptr()) };
        if !parsed.ok {
            self.done = true;
            // a failed parse leaves no event to free
            return Err(self.fault());
        }
        // SAFETY: `yaml_parser_parse` zeroes the whole event before anything else and then fills it
        let raw = Raw(unsafe { slot.assume_init() });
        let marked = convert(&raw.0);
        self.done = !matches!(
            marked,
            Ok(Some(Marked { ref event, .. })) if *event != Event::StreamEnd
        );
        marked
    }

    /// What the library says about its failure.
    #[expect(unsafe_code, reason = "reads the error fields of the parser")]
    fn fault(&self) -> Error {
        // SAFETY: the parser is initialised, and nothing writes to it while this shared borrow of `self` lives
        let parser = unsafe { self.raw.as_ref() };
        let kind = parser.error;
        if kind == yaml_error_type_t::YAML_MEMORY_ERROR || parser.problem.is_null() {
            return Error::Memory;
        }
        // SAFETY: `problem` is not null and points to a NUL terminated literal of the library, which lives for ever
        let problem: &'static CStr = unsafe { CStr::from_ptr(parser.problem.cast()) };
        let marked = matches!(
            kind,
            yaml_error_type_t::YAML_SCANNER_ERROR | yaml_error_type_t::YAML_PARSER_ERROR
        );
        Error::Syntax {
            problem: problem.to_str().unwrap_or("invalid YAML"),
            mark: marked.then(|| mark(parser.problem_mark)),
        }
    }
}

impl Drop for Parser<'_> {
    #[expect(unsafe_code, reason = "frees the parser")]
    fn drop(&mut self) {
        // SAFETY: the parser was initialised in `new` and is deleted only here, once
        unsafe { yaml_parser_delete(self.raw.as_ptr()) };
        let place = self.raw.as_ptr().cast::<MaybeUninit<yaml_parser_t>>();
        // SAFETY: `place` is the pointer `Box::into_raw` gave in `new`, and nothing uses it after this
        drop(unsafe { Box::from_raw(place) });
    }
}

fn mark(mark: yaml_mark_t) -> Mark {
    let count = |n: u64| usize::try_from(n).unwrap_or(usize::MAX);
    Mark {
        index: count(mark.index),
        line: count(mark.line),
        column: count(mark.column),
    }
}

/// An owned copy of `length` bytes of the library.
///
/// # Safety
/// `text` is valid for reads of `length` bytes.
#[expect(unsafe_code, reason = "copies a string of the library")]
unsafe fn owned(text: *const u8, length: usize, at: Mark) -> Result<String, Error> {
    // SAFETY: the caller's promise; the bytes are copied before the event is freed
    let bytes = unsafe { std::slice::from_raw_parts(text, length) };
    std::str::from_utf8(bytes)
        .map(str::to_owned)
        .map_err(|_| Error::NotUtf8 { mark: at })
}

/// An owned copy of a NUL terminated string of the library; `None` for a null pointer.
///
/// # Safety
/// `text` is null or points to a NUL terminated string.
#[expect(unsafe_code, reason = "copies a string of the library")]
unsafe fn terminated(text: *const u8, at: Mark) -> Result<Option<String>, Error> {
    if text.is_null() {
        return Ok(None);
    }
    // SAFETY: not null, so it is NUL terminated by the caller's promise
    let text = unsafe { CStr::from_ptr(text.cast()) };
    text.to_str()
        .map(|text| Some(text.to_owned()))
        .map_err(|_| Error::NotUtf8 { mark: at })
}

const fn collection(flow: bool) -> CollectionStyle {
    if flow {
        CollectionStyle::Flow
    } else {
        CollectionStyle::Block
    }
}

/// The event as an owned value; `None` for the empty event.
#[expect(unsafe_code, reason = "reads the union of the event by its type")]
fn convert(raw: &yaml_event_t) -> Result<Option<Marked>, Error> {
    let start = mark(raw.start_mark);
    let event = match raw.type_ {
        yaml_event_type_t::YAML_STREAM_START_EVENT => Event::StreamStart,
        yaml_event_type_t::YAML_STREAM_END_EVENT => Event::StreamEnd,
        yaml_event_type_t::YAML_DOCUMENT_START_EVENT => {
            // SAFETY: the type says which member of the union the library filled
            let document = unsafe { raw.data.document_start };
            // SAFETY: the version of a document start is null or points to one the event owns
            let version = unsafe { document.version_directive.as_ref() };
            Event::DocumentStart {
                version: version.map(|version| (version.major, version.minor)),
            }
        }
        yaml_event_type_t::YAML_DOCUMENT_END_EVENT => Event::DocumentEnd,
        yaml_event_type_t::YAML_ALIAS_EVENT => {
            // SAFETY: the type says which member of the union the library filled
            let alias = unsafe { raw.data.alias };
            // SAFETY: the anchor of an event is null or NUL terminated, and lives as long as the event
            let anchor = unsafe { terminated(alias.anchor, start) }?;
            Event::Alias {
                anchor: anchor.unwrap_or_default(),
            }
        }
        yaml_event_type_t::YAML_SCALAR_EVENT => {
            // SAFETY: the type says which member of the union the library filled
            let scalar = unsafe { raw.data.scalar };
            let length = usize::try_from(scalar.length).map_err(|_| Error::Memory)?;
            // SAFETY: the value of a scalar event holds `length` bytes (it may hold NUL) and lives as long as the event
            let value = unsafe { owned(scalar.value, length, start) }?;
            Event::Scalar {
                // SAFETY: the anchor of an event is null or NUL terminated, and lives as long as the event
                anchor: unsafe { terminated(scalar.anchor, start) }?,
                // SAFETY: the tag of an event is null or NUL terminated, and lives as long as the event
                tag: unsafe { terminated(scalar.tag, start) }?,
                value,
                style: match scalar.style {
                    yaml_scalar_style_t::YAML_SINGLE_QUOTED_SCALAR_STYLE => {
                        ScalarStyle::SingleQuoted
                    }
                    yaml_scalar_style_t::YAML_DOUBLE_QUOTED_SCALAR_STYLE => {
                        ScalarStyle::DoubleQuoted
                    }
                    yaml_scalar_style_t::YAML_LITERAL_SCALAR_STYLE => ScalarStyle::Literal,
                    yaml_scalar_style_t::YAML_FOLDED_SCALAR_STYLE => ScalarStyle::Folded,
                    _ => ScalarStyle::Plain,
                },
            }
        }
        yaml_event_type_t::YAML_SEQUENCE_START_EVENT => {
            // SAFETY: the type says which member of the union the library filled
            let sequence = unsafe { raw.data.sequence_start };
            Event::SequenceStart {
                // SAFETY: the anchor of an event is null or NUL terminated, and lives as long as the event
                anchor: unsafe { terminated(sequence.anchor, start) }?,
                // SAFETY: the tag of an event is null or NUL terminated, and lives as long as the event
                tag: unsafe { terminated(sequence.tag, start) }?,
                style: collection(
                    sequence.style == yaml_sequence_style_t::YAML_FLOW_SEQUENCE_STYLE,
                ),
            }
        }
        yaml_event_type_t::YAML_SEQUENCE_END_EVENT => Event::SequenceEnd,
        yaml_event_type_t::YAML_MAPPING_START_EVENT => {
            // SAFETY: the type says which member of the union the library filled
            let mapping = unsafe { raw.data.mapping_start };
            Event::MappingStart {
                // SAFETY: the anchor of an event is null or NUL terminated, and lives as long as the event
                anchor: unsafe { terminated(mapping.anchor, start) }?,
                // SAFETY: the tag of an event is null or NUL terminated, and lives as long as the event
                tag: unsafe { terminated(mapping.tag, start) }?,
                style: collection(mapping.style == yaml_mapping_style_t::YAML_FLOW_MAPPING_STYLE),
            }
        }
        yaml_event_type_t::YAML_MAPPING_END_EVENT => Event::MappingEnd,
        _ => return Ok(None),
    };
    Ok(Some(Marked {
        event,
        start,
        end: mark(raw.end_mark),
    }))
}
