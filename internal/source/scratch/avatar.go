package scratch

const MaxAvatarBytes = 2 << 20

func ValidAvatar(data []byte) bool {
	if len(data) == 0 || len(data) > MaxAvatarBytes {
		return false
	}
	image, err := CheckThumbnail(data)
	return err == nil && (image.Format == "png" || image.Format == "jpeg" || image.Format == "gif")
}
