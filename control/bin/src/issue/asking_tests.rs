use super::*;

fn kept(id: &str, state: certificate::State, from_issuer: bool) -> KeptCertificate {
    KeptCertificate {
        certificate: Some(Certificate {
            id: String::from(id),
            source: Some(if from_issuer {
                certificate::Source::Issuer(certificate::FromIssuer {
                    issuer: String::from("acme"),
                })
            } else {
                certificate::Source::Secrets(certificate::FromSecrets::default())
            }),
            state: state as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// `kept` issued, to expire `in_seconds` from `now`.
fn expiring(id: &str, now: SystemTime, in_seconds: i64) -> KeptCertificate {
    let mut issued = kept(id, certificate::State::Issued, true);
    if let Some(certificate) = issued.certificate.as_mut() {
        certificate.expires = Some(prost_types::Timestamp {
            seconds: seconds(now) + in_seconds,
            nanos: 0,
        });
    }
    issued
}

#[test]
fn only_a_certificate_from_an_issuer_that_is_pending_renewing_failed_or_running_out_is_wanted() {
    let now = SystemTime::now();
    let why = |kept: &KeptCertificate| {
        wanted(kept, now).map(|wanted| (wanted.asked, wanted.failed, wanted.running_out))
    };
    assert_eq!(
        why(&kept("crt_a", certificate::State::Pending, true)),
        Some((true, false, false))
    );
    assert_eq!(
        why(&kept("crt_b", certificate::State::Failed, true)),
        Some((false, true, false))
    );
    assert_eq!(
        why(&KeptCertificate {
            renewing: true,
            ..kept("crt_c", certificate::State::Issued, true)
        }),
        Some((true, false, false))
    );
    assert_eq!(
        why(&expiring("crt_soon", now, 3_600)),
        Some((false, false, true)),
        "an issued certificate an hour from its end runs out"
    );
    assert_eq!(
        why(&expiring("crt_later", now, 365 * 86_400)),
        None,
        "one a year from its end is not wanted"
    );
    assert_eq!(why(&kept("crt_d", certificate::State::Issued, true)), None);
    assert_eq!(
        why(&kept("crt_e", certificate::State::Pending, false)),
        None,
        "a certificate from secrets is never asked of an issuer"
    );
}

#[test]
fn a_certificate_issued_and_then_failed_waits_before_it_is_first_asked_for_again() {
    let mut asking = Asking::default();
    let now = SystemTime::now();
    let grounds = [true];
    let pending = wanted(&kept("crt_a", certificate::State::Pending, true), now).expect("wanted");
    assert!(
        asking.due_for("crt_a", pending, &grounds),
        "a pending certificate is asked for at once"
    );
    asking.renewed.insert(String::from("crt_a"), Instant::now());
    asking
        .grounds
        .insert(String::from("crt_a"), grounds.to_vec());
    let issued = [kept("crt_a", certificate::State::Issued, true)];
    asking.forget_all_but(&still_wanted(issued.iter(), now));
    let failed = wanted(&kept("crt_a", certificate::State::Failed, true), now).expect("wanted");
    assert!(
        !asking.due_for("crt_a", failed, &grounds),
        "its failure, seen first, is only noted"
    );
    assert!(
        !asking.due_for("crt_a", failed, &grounds),
        "and it waits AGAIN before it is asked for again"
    );
    assert!(
        asking.due_for("crt_a", failed, &[false]),
        "unless its grounds change"
    );
}

#[test]
fn a_certificate_removed_or_no_longer_asked_for_is_forgotten_and_one_busy_is_left_busy() {
    let mut asking = Asking::default();
    for id in ["crt_wanted", "crt_issued", "crt_removed"] {
        asking.renewed.insert(String::from(id), Instant::now());
        asking.grounds.insert(String::from(id), vec![true]);
    }
    asking.busy.insert(String::from("crt_removed"));
    let now = SystemTime::now();
    let certificates = [
        kept("crt_wanted", certificate::State::Failed, true),
        kept("crt_issued", certificate::State::Issued, true),
    ];
    asking.forget_all_but(&still_wanted(certificates.iter(), now));
    let mut renewed: Vec<&String> = asking.renewed.keys().collect();
    renewed.sort();
    let mut grounds: Vec<&String> = asking.grounds.keys().collect();
    grounds.sort();
    assert_eq!(renewed, ["crt_wanted"]);
    assert_eq!(grounds, ["crt_wanted"]);
    assert!(
        asking.busy.contains("crt_removed"),
        "an asking under way ends by itself"
    );
}
