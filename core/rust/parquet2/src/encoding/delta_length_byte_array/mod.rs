mod encoder;

pub use encoder::encode;

#[cfg(test)]
mod tests {
    use crate::encoding::delta_bitpacked;
    use crate::error::Error;

    use super::*;

    #[test]
    fn basic() -> Result<(), Error> {
        let data = vec!["aa", "bbb", "a", "aa", "b"];

        let mut buffer = vec![];
        encode(data.into_iter().map(|x| x.as_bytes()), &mut buffer);

        let mut lengths = delta_bitpacked::Decoder::try_new(&buffer)?;
        let result = lengths
            .by_ref()
            .map(|r| r.map(|v| v as i32))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(result, vec![2, 3, 1, 2, 1]);

        let values = &buffer[lengths.consumed_bytes()..];
        assert_eq!(values, b"aabbbaaab".as_ref());
        Ok(())
    }

    #[test]
    fn many_numbers() -> Result<(), Error> {
        let mut data = vec![];
        for i in 0..136 {
            data.push(format!("a{}", i))
        }
        let expected_values = data.join("");
        let expected_lengths = data.iter().map(|x| x.len() as i32).collect::<Vec<_>>();

        let mut buffer = vec![];
        encode(data.into_iter(), &mut buffer);

        let mut lengths = delta_bitpacked::Decoder::try_new(&buffer)?;
        let result = lengths
            .by_ref()
            .map(|r| r.map(|v| v as i32))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(result, expected_lengths);

        let values = &buffer[lengths.consumed_bytes()..];
        assert_eq!(values, expected_values.as_str().as_bytes());
        Ok(())
    }
}
