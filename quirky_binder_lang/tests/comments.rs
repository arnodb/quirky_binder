use quirky_binder_lang::{
    ast::{Module, ModuleItem},
    location::Span,
    parser::{self, SpannedError, SpannedErrorKind},
};
use rstest::rstest;

type Parser = fn(&str) -> Result<Module<'_>, SpannedError<&str>>;

#[rstest]
#[cfg_attr(feature = "crafted_parser", case::crafted(parser::parse_crafted))]
#[cfg_attr(feature = "nom_parser", case::nom(parser::parse_nom))]
fn comments_between_tokens(#[case] parse: Parser) {
    assert!(parse("/**/// end of file").unwrap().items.is_empty());
    let input = "// /* ignored\r\nuse/**/foo/* a */as/* b */bar; // end\n\
                 pub/* outer /* inner */\n still a comment */flow(// input\n arg) {/**/}";
    let module = parse(input).unwrap();
    let [ModuleItem::UseDeclaration(import), ModuleItem::GraphDefinition(graph)] =
        module.items.as_slice()
    else {
        panic!("unexpected module: {module:?}");
    };
    assert_eq!(import.use_tree, "foo/* a */as/* b */bar");
    assert!(graph.visible);
    assert_eq!(graph.signature.name, "flow");
    assert_eq!(graph.signature.params, ["arg"]);
    // A comment separates tokens, even without spaces around it.
    let input = "use fo/* café */o;";
    let err = parse(input).unwrap_err();
    assert_eq!(err.span, "o");
    assert_eq!(
        Span::span_of_str(input, err.span).start,
        "use fo/* café */".len()
    );
}

#[rstest]
#[cfg_attr(feature = "crafted_parser", case::crafted(parser::parse_crafted))]
#[cfg_attr(feature = "nom_parser", case::nom(parser::parse_nom))]
fn comments_in_filter_params(#[case] parse: Parser) {
    let params = r##"(url: "https://example.org/*", slash: '/', /* ) " ] */
        inner: [1 / 2, // } ) '
        3], body: r#"say("/*"); // literal"#)"##;
    let input = format!("{{ (read/* args */{params} // pipeline\n - write()) }}");
    let module = parse(&input).unwrap();
    let ModuleItem::Graph(graph) = &module.items[0] else {
        panic!("unexpected module: {module:?}");
    };
    let filters = &graph.stream_lines[0].filters;
    assert_eq!(filters[0].filter.params, params);
    assert_eq!(filters[1].filter.name, "write");
}

#[rstest]
#[cfg_attr(feature = "crafted_parser", case::crafted(parser::parse_crafted))]
#[cfg_attr(feature = "nom_parser", case::nom(parser::parse_nom))]
fn unterminated_block_comment(#[case] parse: Parser) {
    for prefix in ["", "// café\nuse foo; ", "{ (read([1, "] {
        let input = format!("{prefix}/* not closed");
        let err = parse(&input).unwrap_err();
        assert_eq!(err.kind, SpannedErrorKind::UnterminatedBlockComment);
        assert_eq!(err.span, "/*");
        assert_eq!(Span::span_of_str(&input, err.span).start, prefix.len());
    }
}

#[cfg(feature = "crafted_parser")]
#[test]
fn comments_in_annotations() {
    let input = r#"#(/* ) */ name: "a//b", // )
    ) /* graph */ {}"#;
    let module = parser::parse_crafted(input).unwrap();
    let ModuleItem::Graph(graph) = &module.items[0] else {
        panic!("unexpected module: {module:?}");
    };
    assert_eq!(graph.annotations.name, Some("a//b"));
}
