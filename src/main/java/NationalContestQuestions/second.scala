package NationalContestQuestions

import org.apache.flink.streaming.api.scala.StreamExecutionEnvironment

object second {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
env.setParallelism(1)


  }
}
