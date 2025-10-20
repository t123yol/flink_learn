package AggergationTransformation
import AggergationTransformation.max.MyKeySelector
import BoundedData.Event
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.streaming.api.scala._
object min {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(4)
    val stream = env.fromElements(Event("mary","./cart",1000L),
      Event("bob","./home",2000L),
      Event("ai","./opt",4000L),
      Event("mary","./opt",5000L),
      Event("mary","./optid=1",6000L),
      Event("mary","./uta",3000L))

    //min在输入流上，对指定的字段求最大值。但只计算指定字段的最大值，其他字段会保留最初第一个数据的值
    //stream.keyBy(new MyKeySelector()).min("timestamp").print()
    //minby的作用与min一样,但minby会返回包含原来指定最小值的整条数据
     stream.keyBy(new MyKeySelector()).maxBy("timestamp").print()
    env.execute()
  }
  class MyKeySelector() extends KeySelector[Event,String]{
    override def getKey(in:Event):String = in.user
  }
}
