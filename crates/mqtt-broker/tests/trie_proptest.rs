//! Property-based testing for TopicTrie wildcard matching conformance.

use mqtt_broker::trie::{TopicTrie, TrieError};
use mqtt_packet::QoS;
use proptest::prelude::*;

proptest! {
    #[test]
    fn test_valid_exact_topics_always_match(
        segment1 in "[a-z0-9_]{1,8}",
        segment2 in "[a-z0-9_]{1,8}",
        client in "[a-z0-9_]{1,6}"
    ) {
        let topic = format!("{}/{}", segment1, segment2);
        let trie = TopicTrie::new();
        trie.subscribe(&client, &topic, QoS::AtLeastOnce).unwrap();

        let matches = trie.match_topic(&topic);
        prop_assert_eq!(matches.len(), 1);
        prop_assert_eq!(&matches[0].client_id, &client);
    }

    #[test]
    fn test_hash_wildcard_matches_any_subpath(
        prefix in "[a-z0-9_]{1,6}",
        sub1 in "[a-z0-9_]{1,6}",
        sub2 in "[a-z0-9_]{1,6}",
        client in "[a-z0-9_]{1,6}"
    ) {
        let filter = format!("{}/#", prefix);
        let trie = TopicTrie::new();
        trie.subscribe(&client, &filter, QoS::AtMostOnce).unwrap();

        // Matches prefix itself
        prop_assert_eq!(trie.match_topic(&prefix).len(), 1);

        // Matches prefix/sub1
        let path1 = format!("{}/{}", prefix, sub1);
        prop_assert_eq!(trie.match_topic(&path1).len(), 1);

        // Matches prefix/sub1/sub2
        let path2 = format!("{}/{}/{}", prefix, sub1, sub2);
        prop_assert_eq!(trie.match_topic(&path2).len(), 1);

        // Does not match other prefixes
        let other = format!("other_{}/{}", prefix, sub1);
        prop_assert_eq!(trie.match_topic(&other).len(), 0);
    }

    #[test]
    fn test_invalid_multi_level_wildcard_rejected(
        prefix in "[a-z0-9_]{1,6}",
        suffix in "[a-z0-9_]{1,6}"
    ) {
        let invalid_filter = format!("{}/#/{}", prefix, suffix);
        prop_assert_eq!(
            TopicTrie::validate_topic_filter(&invalid_filter),
            Err(TrieError::InvalidMultiLevelWildcard)
        );
    }

    #[test]
    fn test_invalid_single_level_wildcard_rejected(
        prefix in "[a-z0-9_]{1,6}"
    ) {
        let invalid_filter = format!("{}plus+", prefix);
        prop_assert_eq!(
            TopicTrie::validate_topic_filter(&invalid_filter),
            Err(TrieError::InvalidSingleLevelWildcard)
        );
    }

    #[test]
    fn test_differential_topic_matches_filter_vs_trie(
        filter in "(a|b|\\+|#)(/(a|b|\\+)){0,3}(/#)?",
        topic in "(a|b|c)(/(a|b|c)){0,3}"
    ) {
        if TopicTrie::validate_topic_filter(&filter).is_ok()
            && TopicTrie::validate_topic_name(&topic).is_ok()
        {
            let trie = TopicTrie::new();
            trie.subscribe("c1", &filter, QoS::AtMostOnce).unwrap();
            let trie_matched = !trie.match_topic(&topic).is_empty();
            let fast_matched = TopicTrie::topic_matches_filter(&filter, &topic);
            prop_assert_eq!(fast_matched, trie_matched);
        }
    }
}
