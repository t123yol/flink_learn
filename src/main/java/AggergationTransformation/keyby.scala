package AggergationTransformation
import BoundedData.Event
import org.apache.flink.api.java.functions.KeySelector
import org.apache.flink.streaming.api.scala._


object keyby {
//按键分区（keyBy）是一种逻辑分区,在 Flink 中，要做聚合，需要先进行分区,这个操作就是通过 keyBy()来完成的。
  // keyBy()是聚合前必须要用到的一个算子。keyBy()通过指定键（key），可以将一条流从逻辑上划分成不同的分区（partitions）。
  //相同的key分到同一个分区，不同的key分配到不同的分区,但具体分到哪一区是不清楚的
  //keyBy()方法需要传入一个参数，这个参数指定了一个或一组 key
def main(args: Array[String]): Unit = {
  val env = StreamExecutionEnvironment.getExecutionEnvironment
  env.setParallelism(4)
  val stream = env.fromElements(Event("mary","./cart",1000L),
    Event("bob","./home",2000L),
    Event("ai","./opt",4000L),
    Event("alice","./uta",3000L))
  //keyby的使用方法:以指定Event的user属性作为key为例
  //1、重写keySelector方法
  stream.keyBy(new MyKeySelector()).print()
  //2、直接指定Event的user属性作为key
 stream.keyBy(_.user).print()
  env.execute()
}
  //传入一个提取
 class MyKeySelector() extends KeySelector[Event,String]{
   override def getKey(in:Event):String = in.user
 }
}
