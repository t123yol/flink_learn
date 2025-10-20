package NationalContestQuestions
object StringUtils {
  // 定义过滤函数
  def isValidData(line: String): Boolean = {
    // 清理数据
    val cleanedLine = line.trim

    // 检查是否包含数字字段 (简单规则：以 I 或 D 开头且后面为数字)
    cleanedLine.matches("""^[ID],"\d+.*""")
  }
//转换数据，读取到的数据表现形式类似于 "123",这个在编译器看来是个整体，如果被编译为字符串类型就会变为""123""的奇特类型546
  def cleanValue(value: String): String = {
    Option(value)
      .getOrElse("")
      .stripPrefix("\"")
      .stripSuffix("\"")
      .trim
  }

  /** 判断是否为合法数字 */
  def isValidNumber(value: String): Boolean = {
    cleanValue(value).matches("""^-?\d+(\.\d+)?$""") // 支持整数和小数
  }


}
