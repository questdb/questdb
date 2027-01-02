mod encoder;

pub use encoder::encode;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encoding::delta_bitpacked;
    use crate::error::Error;

    #[test]
    fn basic() -> Result<(), Error> {
        let data = vec![b"Hello".as_ref(), b"Helicopter"];
        let mut buffer = vec![];
        encode(data.clone().into_iter(), &mut buffer);

        let mut prefix_decoder = delta_bitpacked::Decoder::try_new(&buffer)?;
        let prefixes = prefix_decoder
            .by_ref()
            .map(|r| r.map(|v| v as i32))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(prefixes, vec![0, 3]);

        let rest = &buffer[prefix_decoder.consumed_bytes()..];
        let mut length_decoder = delta_bitpacked::Decoder::try_new(rest)?;
        let lengths = length_decoder
            .by_ref()
            .map(|r| r.map(|v| v as i32))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(lengths, vec![5, 7]);

        let values = &rest[length_decoder.consumed_bytes()..];
        assert_eq!(values, b"Helloicopter");
        Ok(())
    }
}
