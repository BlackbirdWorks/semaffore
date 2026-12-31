//! `speaks_http`: whether the first bytes of a connection are a request of HTTP/1 (the five starts that Go knows), and
//! the bytes it read to tell.

use rstest::rstest;

#[rstest]
#[case::a_get(b"GET / HTTP/1.1\r\n", true)]
#[case::a_post(b"POST /x HTTP/1.1\r\n", true)]
#[case::the_h2_preface_is_not_one_of_the_starts(b"PRI * HTTP/2.0\r\n", false)]
#[case::a_tls_hello(b"\x16\x03\x01\x02\x00", false)]
#[case::other_text(b"hello there", false)]
#[case::a_head(b"HEAD / HTTP/1.1\r\n", true)]
#[case::a_start_that_is_cut_short(b"GE", false)]
#[case::nothing_at_all(b"", false)]
#[tokio::test]
async fn speaks_http(#[case] sent: &[u8], #[case] want: bool) {
    let mut stream = sent;
    let (got, read) = semaffore_http::speaks_http(&mut stream).await.unwrap();
    assert_eq!(got, want);
    assert_eq!(
        read,
        sent[..sent.len().min(5)],
        "the bytes read are given back"
    );
}
