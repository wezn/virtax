use std::collections::BTreeSet;

use super::*;

fn target(text: &str) -> RouteTarget {
    text.parse().expect("a route target")
}

#[test]
fn a_target_is_two_whole_numbers_one_of_them_short() {
    for good in [
        "65100:1001",
        "1:4294967295",
        "4294967295:65535",
        "0:0",
        "65535:65535",
    ] {
        assert!(is_target(good), "{good}");
    }
    for bad in [
        "65100",
        ":1",
        "1:",
        "+1:2",
        "1:+2",
        " 1:2",
        "1:2 ",
        "65536:65536",
        "4294967296:1",
        "1:4294967296",
        "a:b",
        "1:2:3",
    ] {
        assert!(!is_target(bad), "{bad}");
    }
}

#[test]
fn a_target_is_read_as_the_type_its_numbers_need() {
    assert!(matches!(
        target("65100:1001"),
        RouteTarget::TwoOctetAs {
            asn: 65100,
            number: 1001
        }
    ));
    assert!(matches!(
        target("4200001021:5"),
        RouteTarget::FourOctetAs {
            asn: 4_200_001_021,
            number: 5
        }
    ));
}

#[test]
fn targets_of_either_type_with_the_same_numbers_are_one() {
    let four = RouteTarget::FourOctetAs {
        asn: 65100,
        number: 1001,
    };
    assert_eq!(
        four,
        target("65100:1001"),
        "a switch's four-octet target meets the written one"
    );
    assert_eq!(four.to_string(), "65100:1001");
    let imports = BTreeSet::from([target("65100:1001")]);
    assert!(imports.contains(&four));
    assert_ne!(four, target("65100:1002"));
}
