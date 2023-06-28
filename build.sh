set -x

tail_str="06"

image1=cse_20220926_amd64_$tail_str

tag1=hub-new.pingcap.net/yaojingyi/tikv:$image1

docker build -t $tag1 --build-arg ARCH=amd64/ .

docker tag $tag1 $tag1

docker push $tag1




image2=cse_20220926_arm32v7_$tail_str

tag2=hub-new.pingcap.net/yaojingyi/tikv:$image2

docker build -t $tag2 --build-arg ARCH=arm32v7/ .

docker tag $tag2 $tag2

docker push $tag2


manifest_list_name=hub-new.pingcap.net/yaojingyi/tikv-manifest:cse_manifest_latest_20220926_$tail_str

docker manifest create $manifest_list_name --amend $tag1 --amend $tag2

docker manifest push $manifest_list_name
