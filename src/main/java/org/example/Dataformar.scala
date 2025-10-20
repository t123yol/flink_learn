package org.example
import org.apache.flink.api.scala._
object Dataformar {

  def main(args: Array[String]): Unit = {
    // 创建 Flink 执行环境
    val env = ExecutionEnvironment.getExecutionEnvironment

    // 输入文件路径和输出文件路径
    val inputFilePath = "input/online.txt" // 替换为实际输入文件路径
    val outputFilePath = "input/output.txt" // 替换为实际输出文件路径

    // 读取输入文件
    val inputLines: DataSet[String] = env.readTextFile(inputFilePath)

    // 转换逻辑：为每个字段加上双引号
    val formattedLines: DataSet[String] = inputLines.map { line =>
      line.split(",").map(field => s""""$field"""").mkString(",")
    }

    // 将转换后的数据写入输出文件
    formattedLines.writeAsText(outputFilePath)

    // 执行 Flink 作业
    env.execute("Data Format Converter")
}
}
