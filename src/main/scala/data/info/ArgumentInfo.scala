package data.info


final case class ArgumentInfo(
    dataType: String,
    dateString: String,
    inputPathBase: String,
    otherArgs: Seq[String],
)
