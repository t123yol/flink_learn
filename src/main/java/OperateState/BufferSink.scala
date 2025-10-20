package OperateState

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor}
import org.apache.flink.runtime.state.{FunctionInitializationContext, FunctionSnapshotContext}
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.apache.flink.streaming.api.scala._

import scala.collection.mutable.ListBuffer

object BufferSink {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    env.addSource(new ClickSource)
      .assignAscendingTimestamps(_.timestamp)
      .addSink(new BufferSink(10))

  }
  //实现自定义的sinkFunction
  class BufferSink(i: Int) extends SinkFunction[Event] with CheckpointedFunction{
//定义列表状态，保存要缓冲的数据
    var bufferState :ListState[Event]=_
    //定义一个本地变量列表
    val bufferedList = ListBuffer[Event]()

    override def invoke(value: Event, context: SinkFunction.Context): Unit = {
      //缓冲数据
      bufferedList += value

      //判断是否达到了阈值
      if(bufferedList.size == i){
        //输出到外部系统，用打印到控制台模拟
        bufferedList.foreach(data => println(data))
        //清空缓冲
        bufferedList.clear()
      }
    }

    override def snapshotState(functionSnapshotContext: FunctionSnapshotContext): Unit = {
      for(data <- bufferedList){
        bufferState.add(data)
      }
    }

    override def initializeState(functionInitializationContext: FunctionInitializationContext): Unit = {
      bufferState = functionInitializationContext.getOperatorStateStore.getListState(new ListStateDescriptor[Event]("buffer-list",classOf[Event]))
      //判断如果是从故障中恢复，那么就将状态中的数据添加到局部变量中
      if(functionInitializationContext.isRestored){
        import  scala.collection.convert.ImplicitConversions._
        for(data <- bufferState.get()){
          bufferedList += data
        }
      }
    }
  }
}
